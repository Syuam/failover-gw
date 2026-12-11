# failover-gw admin dashboard

独立的管理面板前端（React 18 + TS + Vite，深色运营风格，无 UI 库依赖）。

## 功能

- 可视化曲线：请求量/交付量、延迟 avg/p95、各上游成功率曲线（10s 桶近 1 小时，纯 SVG 零依赖）
- 流量分布：各上游交付占比条
- **跳链瀑布**：点击事件流任意一行，回放该请求的完整换线决策时间轴（哪一跳、结局、耗时）
- key 管理 + key×上游矩阵（见下文路由语义）

- 上游卡片：health/冷却状态、成功率颜色梯度、TTFT、综合分（3s 轮询）
- 模型路由表：targets 按 effective_rank 实时降序，领头羊高亮
- SSE 实时事件流：hop 决策、冷却、交付、全灭，暂停/清空/自动重连
- 粘性会话表：home、剩余 TTL、背叛名单
- 顶栏：网关地址+master key（localStorage 持久化）、连接状态灯

## 构建

```bash
npm install
npm run build    # 产出 dist/（静态文件，任意静态服务器可托管）
```

## 对接

网关侧 `/admin/api/*` 均已开 CORS（`Access-Control-Allow-Origin: *`，master_key 鉴权不变），
面板可以托管在任意源。顶栏"网关地址"留空 = 同源；跨源填全地址（如 `https://gw.example.com`）。
