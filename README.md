# failover-gw

[中文](README.md) | [English](README.en.md)

[![CI](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml/badge.svg)](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

一个自托管的轻量级 **LLM 上游故障切换网关**：一个 OpenAI 兼容入口挡在多个供应商前面，
带首字窗、内容提交判定、冷却、全冷却兜底，客户已经看到输出后绝不重放。

计费、用户和定价留在你现有的网关里：把它的一条渠道指向 `failover-gw`，
让这个服务专职负责上游选择与故障切换。

## 换线语义

每个请求按优先级顺序走一遍候选列表：

1. **首字窗**（默认流式 30s / 非流式 180s）。一跳在窗口内没有产出**有效内容**（可见正文或工具调用）
   就被掐断，换下一个候选——role 帧、reasoning 帧、心跳都不算数，也不会顺延窗口，它们只能证明
   上游活着，不能证明它在产出。第一个有效帧到达之前不向客户端写任何字节，所以切换对客户端完全不可见。
2. **内容提交**。第一个可见的正文增量或工具调用即提交本跳。此后该跳永不重放——之后流断
   了就如实报错，不会换到另一家再发一遍。
3. **空交付**。流结束（`[DONE]`/EOF）但没有任何内容，或 200 JSON 里没有 content/tool_calls，
   都算这一跳失败，换下一家。
4. **冷却**。失败的上游按指数退避冷却（默认 30s → 2m）；交付成功即清零。全部候选都在冷却时，
   会对它们各做一次探测（fail-open / 半开），而不是立刻报错；**探测失败同样按退避重新冷却**——
   这样死亡上游的探测频率收敛到 `cooldown_max`，而不是冷却一过就拿每个用户请求去撞 30s 窗口。

   冷却到期后的重新验证是**单飞**的：同一时刻只放行一个请求去试刚恢复的上游，
   其余并发请求当它还在冷却、直接走备份——死亡上游绝不会吃到一整个并发群的窗口罚时。
   验证结果无定论时（客户端断开、400/429）立即释放验证名额。

   **有意不设后台主动探活**：探活在 LLM 场景不是免费的——每次探测都是一次真实的上游调用，
   烧 token、烧额度、还可能占用限流名额。死亡上游的正确成本是零，所以发现复活只靠真实流量
   （冷却到期后的第一次真实请求，或全冷却时顺手捎带的 fail-open 探测），而不是定期点火。
   代价是恢复感知最多多付一个首字窗的延迟，这笔钱远小于全天候探活的持续开销。
5. **重试分类学（切线 vs 重试）**。失败只有同时满足「便宜 + 大概率瞬态」才值得在同一家重试：
   **连接级错误**（头部前的拒绝/重置，经典半开 keepalive）立即重试一次；**快速 502/503/504**
   （<1.5s 内失败，过载毛刺）300ms 后重试一次；429 按下一条退避。**以下永不重试、直接切线**：
   窗口超时与静默（重试=在同一个死上游再付一遍窗口）、401/402/403（凭证/额度错是确定性的）、
   400/422（请求本身的问题）、空交付（同样输入大概率同样空，多样性比忠诚值钱）、出字之后
   （正确性红线）。慢速 5xx 也不重试——50 秒的失败翻倍不如换家。重试是跳内行为，失败只记一次冷却。
   `fast_retry`（默认 1，负值关闭）、`fast_retry_under`（默认 1.5s）可调。

6. **429 退避**。限流先在同一个上游上重试两次（0.8s、1.6s；上游带 `Retry-After` 时服从之，
   超过 8s 直接换家——等它比换供应商还贵）再换家（fail-open 探测跳不重试）；
   请求错（400/404/409/413/415/422）和 429 不会冷却上游，凭证/额度错（401/402/403）和 5xx 会。
7. **提交后看门狗**（默认 60s）。内容一旦发给客户，这一跳就不能换人重发了；但上游仍可能中途
   挂死。看门狗监测提交后的上游沉默：任何一个字节（包括空白和心跳帧）都会续命，超时静默则掐断
   上游连接——客户端如实看到流中断，而不是永远挂着。
8. **整单超时**（默认 360s）约束整条链的候选遍历预算；提交后由上面的看门狗接管。

## 快速开始

```bash
go build -o failoverd ./cmd/failoverd
cp config.example.yaml config.yaml   # 改 upstreams 和 models
export PRIMARY_API_KEY=... SECONDARY_API_KEY=...
./failoverd -config config.yaml
```

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-model","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

## 动态打分与会话粘性

**加权优先级（客户第一）**：priority 不是绝对顺序，只是加权公式的一项——

```
有效排序分 = priority + priority_weight × 实测成功率   （weight 默认 2）
```

成功率差 `1/weight`（默认 0.25 即 25 个点）顶一层 priority。例：A 优先级 3、成功率 30%，
B 优先级 2、成功率 80% → A=3.6 < B=3.6+，**B 接单**。便宜层必须用可靠性证明它配得上便宜；
客户拿到答案永远比忠诚于成本排序重要。`priority_weight: 0` 退回严格静态顺序。

**会话粘性**（`sticky_ttl` 默认 30m）：长会话固定落同一家上游能吃满上游 prompt cache
（命中部分计费打一折到五折），所以同一个会话（按 system+首条 user 消息哈希）会记住
"最近成功的那家"并优先回家——只要它没在冷却、且成功率差距不超过 `sticky_margin`（默认 0.2）。
家死了立即改嫁并更新记忆；家烂透了（成功率差超过容差）也会被休——缓存省钱不值得陪葬。
速度差不拆散会话：回家慢一点比丢了缓存划算。

**迁移是单程票**：对本会话失过约的上游进"背叛名单"——它后来恢复了、甚至重新当上领头羊，
这个会话也不回头，因为搬回去要再付一次缓存重建的钱。新会话没有这段历史，该用哪家用哪家。
背叛名单只影响有记忆的会话，且永远服从"至少有家能接"的底线——全部候选都有名单时按没有处理，
绝不因为记仇制造停摆。

**证据有半衰期**（`evidence_half_life` 默认 10m）：测量证据随时间向中性回归。没有衰减的话
被压制的上游永远拿不到流量自证清白（探索-利用死锁）；有了衰减，老失败的权重自然消散，
恢复的上游凭本事重新赢回流量。

## 测量驱动的同层排序

配置里的 priority 是成本/质量分层，**永不跨越**；但同优先级的候选之间，网关按实测证据排序：
每个上游的交付成功率（EWMA）和首字耗时被持续记录，长期爱静默死亡的会让位给稳定的，
用户不再为静态排序盲区反复白付首字窗。观测面：`failover_upstream_success_rate` /
`failover_upstream_ttft_seconds`（`/metrics` gauge）。

## 多租户 key 与池切分

**API Keys**（`/admin/api/keys` CRUD，Redis 透写持久化）：创建时完整 token 只显示一次；
中文备注可改、可启停、可删除。**key 与上游是多对多绑定**——绑定了上游的 key 只能在绑定的
池子里换线，** failover 也不能越界**；不绑任何上游 = 全池（默认，向后兼容）。
master_key 依旧全池通吃并管理 admin API。

**key 的模型维度**：key 可挂 `models` 表——列出的模型才可用（其余 403，先于任何上游调用）；
每个模型可独立配 `upstreams`（渠道子集）和 `priority_override`（按上游重排优先级），
同一把 key 在不同模型上可以走完全不同的换线链；不配置 = 全模型全链（默认）。

**per-key 成功率与优先度**：每把 key 在每个上游独立记账（EWMA），路由时
`有效分 = priority + weight × 该 key 自己的成功率`——一个租户踩到的烂上游不影响其他租户的排序。
样本不足时回落全池证据（新 key 继承车队智慧而不是睁眼瞎）。
`/admin/api/matrix` 输出 key×上游 矩阵：成功率（带 * 标记全池兜底格）+ 有效优先度。

## 管理面板

`admin/` 目录是一个独立的 React+Vite 前端（深色运营仪表板）：上游健康/成功率卡片、
模型路由实时排序、SSE 跳决策事件流、粘性会话表。`npm run build` 出静态文件后可托管在任意源——
`/admin/api/*` 已开 CORS，master_key 鉴权不变。

## 状态持久化（可选）

`redis_url` 非空时，冷却状态、会话粘性记忆和测量证据**每次变更实时写入 Redis**（透写非快照），
重启后从 live keys 水合恢复——没有快照窗口期，滚动部署零记忆损失。设计边界：

- **内存仍是权威**：读路径零 Redis 往返；写入是 fire-and-log，Redis 挂了只影响持久化不影响流量
- **单实例语义**：多实例共享一个 Redis 时冷却/粘性/证据自然同步，但单飞验证槽仍是实例内的
- **水合即真相**：粘性 TTL 从 Redis key 自身的 TTL 恢复，背叛名单按绝对过期时间恢复

## 错误清洗

用户永远不会看到上游的错误原貌。两层规则：

1. **终局报错统一形状**：所有候选耗尽时返回一致的 OpenAI 格式错误（`server_error` /
   `upstream_unavailable`），不含上游身份、不含上游错误原文、不含供应商拓扑——那些是
   运营情报，也会干扰 SDK 的重试判断。上游的失败要么被换线完全隐藏，要么被压平成这一个形状。
2. **流式中途死亡必须出声**：已交付内容的流被掐断时，追加统一错误帧（说明输出不完整）
   再结束——静默截断的流看起来就像"答完了但话说到一半"，比明确报错更糟糕。唯一例外：
   内容已完整（finish 帧已到）只是缺 `[DONE]` 终结符的，补发 `[DONE]` 正常收尾，不惊扰客户。

## 接口

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/v1/chat/completions` | OpenAI 兼容对话，流式与非流式 |
| GET | `/v1/models` | 已配置的模型名 |
| GET | `/healthz` | 存活 + 各上游冷却状态 |
| GET | `/metrics` | Prometheus 文本指标 |
| GET | `/admin/api/upstreams` | 上游状态+成功率+打分（JSON，供面板） |
| GET | `/admin/api/models` | 模型路由表+有效排序分 |
| GET | `/admin/api/sticky` | 活跃粘性会话 |
| GET | `/admin/api/events` | 近期跳决策事件（ring buffer） |
| GET | `/admin/api/events/stream` | SSE 实时事件流 |

## 配置

见 `config.example.yaml`，支持 `${ENV}` 环境变量展开。

| 键 | 默认 | 含义 |
|---|---|---|
| `listen` | `:8080` | 监听地址 |
| `master_key` | 空 | 可选的本网关 Bearer key（设置后保护全部端点含 `/healthz` `/metrics`） |
| `window` | `30s` | 流式单跳首字窗（硬预算，activity 不顺延） |
| `nonstream_window` | `180s` | 非流式单跳窗口 |
| `order_timeout` | `360s` | 整单候选遍历预算 |
| `stall_timeout` | `60s` | 提交后上游沉默看门狗 |
| `window_per_1k` | `2s` | 动态窗口：每 1k 输入 token 追加的首字预算 |
| `window_max_extra` | `120s` | 动态追加的上限 |
| `cooldown_base` / `cooldown_max` | `30s` / `2m` | 冷却退避上下限 |
| `upstreams[]` | — | `name`、`kind`（`openai` 或 `anthropic`）、`base_url`（含 `/v1`）、`api_key`、`headers`、可选 `window` |
| `models{}` | — | 客户端模型 → 有序 `{upstream, model, priority, weight}`，每条可带 `window` |

**窗口随请求大小缩放**：prefill 时间随输入线性增长——200k token 的会话花几分钟出首字是
物理常态，一句话的闲聊却该快速换线。有效窗口 = 基准 + tokens/1000 × `window_per_1k`
（封顶 `window_max_extra`）；token 用 chars/4 估算——它只是给超时定预算，不是计费。
覆盖关系不变：target/上游显式 `window` 替换的是**基准**，缩放照常叠加。

**慢上游必须校准窗口**：硬窗口分不清「死了」和「慢」——超长上下文场景上游 40s+ 才出首个 token
是常态。全局 30s 一刀切会误杀慢上游，更糟的是**级联灭绝**：每个候选依次被掐，用户拿到 502，
其实池子里每家都能答，只是都慢。给慢上游在 `upstreams[].window` 或单条绑定的 `window` 配大预算
（target 级 > upstream 级 > 全局），真死检测代价变长的部分就是校准值本身——这是物理极限，
不是设计缺陷。

## 部署

```bash
sudo install -m 755 failoverd /usr/local/bin/failoverd
sudo install -d /etc/failover-gw
sudo install -m 600 config.yaml /etc/failover-gw/config.yaml
sudo install -m 600 /dev/null /etc/failover-gw/env   # API key 写成 KEY=value
sudo install -m 644 deploy/failover-gw.service /etc/systemd/system/
sudo systemctl enable --now failover-gw
```

Docker：`docker run -p 8080:8080 -v $PWD/config.yaml:/config.yaml:ro -e PRIMARY_API_KEY ghcr.io/syuam/failover-gw:latest`
（镜像入口读 `/config.yaml`，可用 `-config` 覆盖）。

不起服务校验配置：`failoverd -config config.yaml -check`。

响应带 `X-Failover-Upstream`（实际服务的供应商）；最终 502 带
`X-Failover-Attempts`（尝试了几跳）。

## 指标

```
failover_requests_total{model,result}
failover_hops_total{upstream,outcome}     # delivered|empty|window|error|client_gone
failover_hop_duration_seconds_sum{upstream}
failover_hop_duration_seconds_count{upstream}
```

## 现状

- OpenAI 兼容上游：完整支持（流式 + 非流式）。
- Anthropic 上游：文本转换（OpenAI 入、Messages 出、OpenAI SSE 回）。带 tools、tool_calls、
  `tool` 消息或图片的请求返回 400，等完整转换器落地。
- `-version` 打印构建信息；`-check` 校验配置后退出。
- 计划：Gemini 原生上游、Anthropic tools/tool_calls 完整转换、多 key 池、配置热加载、
  管理 API、按模型覆盖首字窗。

## 许可

Apache-2.0，见 `LICENSE` 与 `NOTICE`。
