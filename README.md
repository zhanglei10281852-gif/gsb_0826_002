# localproxy — 高可靠本地反向代理

纯 Go 标准库实现（零外部依赖、不依赖任何外部托管服务）的反向代理后端服务，支持 HTTP 与 WebSocket 转发、静态/动态上游路由、按目标熔断、安全重试、流式传输与优雅停机。

## 构建与运行

```bash
go build -o localproxy .
./localproxy -config config.example.json
# Windows: localproxy.exe -config config.example.json
```

- 发送 `SIGINT` / `SIGTERM`（Ctrl+C）触发优雅停机。
- 配置存于 JSON 文件，进程重启后直接再次加载同一文件即可继续使用。

## 配置说明

| 字段 | 默认 | 说明 |
|---|---|---|
| `listen_addr` | `:8080` | 代理监听地址 |
| `status_addr` | 空 | 状态观测接口独立监听地址；为空时复用代理端口的 `/__proxy/status` |
| `shutdown_timeout` | `10s` | 优雅停机等待在途请求完成的最长时间 |
| `upstream_timeout` | `30s` | 等待上游响应头的最长时间（超时计入该目标失败） |
| `breaker.failure_threshold` | `3` | 单目标连续失败达到该次数后熔断 |
| `breaker.cooldown` | `5s` | 熔断隔离时长；冷却结束进入半开 |
| `retry.max_attempts` | `2` | 单请求最大尝试次数（含首次），按可用目标数封顶 |
| `registry.max_dynamic_targets` | `1024` | 动态目标状态数量上限（LRU 淘汰） |
| `registry.idle_ttl` | `10m` | 动态目标空闲回收时长 |
| `registry.sweep_interval` | `30s` | 回收扫描周期 |

### 路由

每条路由按 **Host 头 + 路径前缀** 匹配（精确主机匹配优先，其次取最长前缀）：

- **静态上游**：`upstreams` 列表，轮询选择；`strip_prefix` 可剥离路径前缀。
- **动态目标**：配置 `dynamic` 后，请求路径 `{path_prefix}<host[:port]>/<rest>` 在运行时解析出目标并转发，例如
  `GET /dyn/127.0.0.1:9005/a/b` → `http://127.0.0.1:9005/a/b`。
  `loopback_only: true` 时仅允许回环目标，防止成为开放代理。

## 可靠性语义

- **流式传输**：请求体与响应体均边到边流式转发（`FlushInterval=-1`），从不为重试而整体缓冲大文件；SSE/WebSocket 等长连接语义完整保留。
- **按目标熔断**：每个实际解析出的目标（`scheme://host:port`）拥有独立熔断器。连续失败达阈值 → 打开并快速拒绝，响应 `503 + Retry-After`；冷却结束 → 半开，同一时刻仅放行一个探测请求；探测成功恢复，失败重新隔离。某个目标熔断不影响其它目标。
- **安全重试**：仅对**尚未开始返回**（未收到上游响应头）且**可安全重放**的请求（`GET/HEAD/OPTIONS` 且无请求体）自动换目标重试；带请求体的请求失败即返回 502，绝不重复提交。调用方主动取消不计入上游故障。
- **状态回收**：动态目标状态受 LRU 上限与空闲 TTL 双重约束；在途请求中的目标不会被回收；静态目标永不回收。
- **优雅停机**：停止接收新连接 → 等待在途请求完成（受 `shutdown_timeout` 限制）→ 显式关闭被劫持的 WebSocket 连接 → 停止回收协程。

## 状态观测

`GET /__proxy/status` 返回 JSON：运行时长、被劫持连接数、路由表，以及每个目标的状态（`closed/open/half-open`）、连续失败数、累计请求/失败、在途数、建议重试等待秒数、最近错误等。

## 测试

```bash
go test ./... -count=1 -race
```

全部使用真实本地监听的上游，覆盖：HTTP 主机/路径路由、请求体与响应体流式传输、WebSocket 端到端回声、熔断快速拒绝与 `Retry-After`、并发半开单探测、重试边界（GET 重试成功 / POST 不重复提交）、动态目标隔离、LRU/TTL 状态回收（含在途保护）、调用方取消不计故障、优雅停机（在途完成 + WebSocket 关闭）与配置跨重启复用。
