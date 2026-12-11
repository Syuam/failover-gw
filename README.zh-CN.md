# failover-gw

[English](README.md) | [中文](README.zh-CN.md)

[![CI](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml/badge.svg)](https://github.com/Syuam/failover-gw/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

一个自托管的轻量级 **LLM 上游故障切换网关**：一个 OpenAI 兼容入口挡在多个供应商前面，
带首字窗、内容提交判定、冷却、全冷却兜底，客户已经看到输出后绝不重放。

计费、用户和定价留在你现有的网关里：把它的一条渠道指向 `failover-gw`，
让这个服务专职负责上游选择与故障切换。

## 换线语义

每个请求按优先级顺序走一遍候选列表：

1. **首字窗**（默认流式 30s / 非流式 180s）。一跳在窗口内一直静默就被掐断，换下一个候选。
   第一个有效帧到达之前不向客户端写任何字节，所以切换对客户端完全不可见。
2. **内容提交**。第一个可见的正文增量或工具调用即提交本跳。此后该跳永不重放——之后流断
   了就如实报错，不会换到另一家再发一遍。
3. **空交付**。流结束（`[DONE]`/EOF）但没有任何内容，或 200 JSON 里没有 content/tool_calls，
   都算这一跳失败，换下一家。
4. **冷却**。失败的上游按指数退避冷却（默认 30s → 2m）；交付成功即清零。全部候选都在冷却时，
   会对它们各做一次探测（fail-open），而不是立刻报错。
5. **429 退避**。限流先在同一个上游上重试两次（0.8s、1.6s）再换家；请求错
   （400/404/409/413/415/422）和 429 不会冷却上游，凭证/额度错（401/402/403）和 5xx 会。
6. **整单超时**（默认 360s）兜住整条链。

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

## 接口

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/v1/chat/completions` | OpenAI 兼容对话，流式与非流式 |
| GET | `/v1/models` | 已配置的模型名 |
| GET | `/healthz` | 存活 + 各上游冷却状态 |
| GET | `/metrics` | Prometheus 文本指标 |

## 配置

见 `config.example.yaml`，支持 `${ENV}` 环境变量展开。

| 键 | 默认 | 含义 |
|---|---|---|
| `listen` | `:8080` | 监听地址 |
| `master_key` | 空 | 可选的本网关 Bearer key |
| `window` | `30s` | 流式单跳首字窗 |
| `nonstream_window` | `180s` | 非流式单跳窗口 |
| `order_timeout` | `360s` | 整单预算 |
| `cooldown_base` / `cooldown_max` | `30s` / `2m` | 冷却退避上下限 |
| `upstreams[]` | — | `name`、`kind`（`openai` 或 `anthropic`）、`base_url`（含 `/v1`）、`api_key`、`headers` |
| `models{}` | — | 客户端模型 → 有序 `{upstream, model, priority, weight}` |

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
