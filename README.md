# Athena — 高可靠反向代理

Athena 是一个用 Go 实现的、零外部托管服务依赖的高可靠反向代理。支持 HTTP 与 WebSocket 转发、基于主机与路径的静态路由、运行时动态目标解析、每目标独立熔断器、安全重试边界、流式传输、空闲状态回收、状态持久化以及优雅停机。

## 特性

- **HTTP / WebSocket 反向代理**：基于 `net/http/httputil` 与 `gorilla/websocket`，双向流式。
- **灵活路由**：按 Host + PathPrefix 匹配静态路由；动态路由可在运行时从查询参数或路径中解析上游目标。
- **流式传输**：请求体与响应体不做整体缓存，支持大文件与 SSE；`FlushInterval=-1` 即时刷新。
- **每目标独立熔断器**：连续失败达到阈值后快速拒绝（503 + `Retry-After`），冷却后半开探测，同一时刻仅允许一个探测请求，成功恢复、失败重新隔离。
- **安全重试**：仅对幂等方法（GET/HEAD/OPTIONS/TRACE）且请求体可重放（`GetBody != nil` 或无 body）的请求，在连接级错误（尚未收到响应头）时自动重试，绝不重复提交。
- **目标隔离**：某个上游故障不影响其他目标。
- **有界回收**：长期不再使用的动态目标熔断器状态按 `idle_ttl` 自动回收；有 in-flight 请求或处于半开状态的不回收。
- **状态持久化**：熔断器状态写入本地 JSON 文件，重启后恢复；若冷却已过则自动转为半开。
- **可观测性**：`/status`（JSON）、`/metrics`（Prometheus 文本）、`/healthz`。
- **优雅停机**：收到 SIGINT/SIGTERM 后停止接收新请求，等待 in-flight 请求完成，持久化状态后退出。

## 目录结构

```
Athena/
├── main.go                          # 入口
├── config.yaml                      # 示例配置
├── internal/
│   ├── config/config.go             # 配置结构、校验与 YAML 加载
│   ├── circuit/
│   │   ├── breaker.go               # 单目标熔断器（closed/open/half_open）
│   │   └── registry.go              # 目标注册表、回收、持久化
│   ├── resolver/resolver.go         # 静态/动态路由匹配与 URL 重写
│   ├── proxy/
│   │   ├── http.go                  # HTTP 反向代理、熔断 Transport、重试
│   │   └── websocket.go             # WebSocket 双向代理
│   ├── obs/
│   │   ├── logger.go                # 结构化日志（text/json）
│   │   └── status.go                # /status、/metrics、/healthz
│   └── server/server.go             # 编排、优雅停机
└── proxy_test.go                    # 端到端集成测试
```

## 快速开始

### 前置条件

- Go 1.21+（开发使用 1.26）

### 构建与运行

```bash
# 编译
go build -o athena .

# 使用示例配置启动
./athena -config config.yaml
```

服务默认监听 `:8080`。

### 运行测试

```bash
go test -v -count=1 -timeout 90s ./...
```

所有测试使用真实的本地 HTTP/WebSocket 上游（`net/http/httptest`），不依赖任何外部托管服务。

## 配置说明

配置文件为 YAML 格式，见 [config.yaml](file:///e:/newGsb/generated/question-exchange/questions/GSB-002/Athena/config.yaml)。

```yaml
listen: ":8080"                     # 监听地址
state_file: "./athena_state.json"   # 熔断器状态持久化路径
graceful_shutdown_timeout: 30s      # 优雅停机最大等待时间
upstream_timeout: 30s               # 上游响应头超时
max_idle_conns_per_host: 32         # 每上游空闲连接池大小

logging:
  level: "info"                     # debug|info|warn|error
  format: "text"                    # text|json

circuit_breaker:
  failure_threshold: 5              # 连续失败多少次后打开
  cooldown: 30s                     # 打开后多久进入半开
  half_open_max_probes: 1           # 半开时允许的并发探测数
  idle_ttl: 10m                     # 空闲目标多久后回收

routes:
  - name: "local-api"
    path_prefix: "/"
    upstream: "http://127.0.0.1:9001"

  - name: "local-ws"
    path_prefix: "/ws"
    upstream: "ws://127.0.0.1:9002"

  - name: "vhost"
    host: "api.example.com"
    path_prefix: "/"
    upstream: "http://127.0.0.1:9003"

  - name: "dynamic"
    path_prefix: "/proxy/"
    dynamic: true
```

### 路由字段

| 字段 | 说明 |
|------|------|
| `name` | 路由唯一名称 |
| `host` | 可选，按 Host 头精确匹配 |
| `path_prefix` | 路径前缀匹配；更长的前缀优先 |
| `upstream` | 静态上游 URL（http/https/ws/wss） |
| `dynamic` | 设为 `true` 时启用运行时目标解析 |
| `strip_path` | 可选，转发前从路径中去除的前缀 |

### 动态路由

动态路由支持两种方式指定上游目标：

1. **查询参数（推荐，避免客户端 URL 规范化）**：
   ```
   GET http://athena/proxy?target=http%3A%2F%2F127.0.0.1%3A9001%2Fapi%2Fv1
   ```
   代理会将请求转发到 `http://127.0.0.1:9001/api/v1`，其余路径追加在 target 路径之后。

2. **路径内嵌（需要客户端保留双斜杠）**：
   ```
   GET http://athena/proxy/http://127.0.0.1:9001/api/v1
   ```

动态路由同样为每个解析出的目标维护独立的熔断器，并受 `idle_ttl` 回收约束。

## 熔断器行为

每个上游目标（`scheme://host[:port]`）独立维护状态机：

```
         连续失败达阈值
  Closed ───────────────► Open
     ▲                     │
     │ 探测成功            │ 冷却到期
     │                     ▼
     └─────────────── HalfOpen
                     探测失败 → Open
```

- **Closed（关闭）**：正常放行，记录连续失败。
- **Open（打开）**：快速拒绝新请求，返回 `503 Service Unavailable`，携带 `Retry-After` 与 `X-Athena-Circuit: open`。
- **HalfOpen（半开）**：冷却结束后进入，同一时刻最多允许 `half_open_max_probes` 个探测请求；探测成功转为 Closed，失败重新 Open。

连接错误、超时、5xx 响应均计为失败；2xx/3xx/4xx 计为成功。

## 重试边界

自动重试仅在以下全部条件满足时发生：

1. 请求方法幂等（GET、HEAD、OPTIONS、TRACE）。
2. 请求体为 `nil`，或 `req.GetBody` 可用（可安全重放）。
3. 错误发生在收到响应头之前（连接拒绝、连接重置、EOF、超时）。
4. 最多重试 2 次（共 3 次尝试），退避间隔递增。

POST/PUT/PATCH/DELETE 以及流式 body（`GetBody == nil`）绝不自动重试，避免重复提交。5xx 响应已开始返回，也不重试。

## 观测接口

### `GET /status`

返回 JSON 格式的服务与所有熔断器状态：

```json
{
  "service": "athena",
  "version": "1.0.0",
  "uptime": "1m23s",
  "start_time": "2026-08-26T...",
  "stats": {
    "requests_total": 1234,
    "requests_active": 5,
    "responses_2xx": 1200,
    "responses_4xx": 20,
    "responses_5xx": 14,
    "retries_total": 7,
    "circuit_rejects": 3
  },
  "breakers": [
    {
      "key": "http://127.0.0.1:9001",
      "state": "closed",
      "consecutive_failures": 0,
      "in_flight": 2,
      "total_successes": 1200,
      "total_failures": 14,
      "total_rejections": 3
    }
  ]
}
```

### `GET /metrics`

Prometheus 文本格式指标，包含 `athena_uptime_seconds`、`athena_requests_total`、`athena_responses_total{code_class=...}`、`athena_circuit_breaker_state{target=...}` 等。

### `GET /healthz`

返回 `200 OK`，用于存活探针。

## 优雅停机

1. 收到 `SIGINT` 或 `SIGTERM`。
2. 设置停机标志，新请求返回 `503`（`Connection: close`）。
3. 调用 `http.Server.Shutdown`，等待 in-flight 请求完成（最多 `graceful_shutdown_timeout`）。
4. 持久化熔断器状态到 `state_file`。
5. 退出。

若超时仍有未完成请求，强制关闭连接。

## 测试覆盖

测试位于 [proxy_test.go](file:///e:/newGsb/generated/question-exchange/questions/GSB-002/Athena/proxy_test.go) 和 [internal/circuit/](file:///e:/newGsb/generated/question-exchange/questions/GSB-002/Athena/internal/circuit)，覆盖：

- HTTP 基本转发、POST body 转发
- 流式大文件传输（验证首字节延迟）
- WebSocket 双向通信
- 5xx 触发熔断、熔断后 503、冷却后恢复
- 目标隔离（一个目标故障不影响其他）
- GET 幂等请求自动重试
- POST/有 body 请求不重试
- flaky 连接前两次关闭后第三次成功的重试
- 动态路由（查询参数方式）与非法目标拒绝
- 半开状态并发探测（20 并发仅 1 个到达上游）
- 空闲熔断器自动回收
- 客户端取消传播到上游 context
- 熔断器状态持久化与重启恢复
- 优雅停机：in-flight 请求完成、新请求被拒绝
- WebSocket 熔断器拒绝
- /status、/metrics、/healthz 接口

## 依赖

- [github.com/gorilla/websocket](https://github.com/gorilla/websocket) — WebSocket 实现
- [gopkg.in/yaml.v3](https://gopkg.in/yaml.v3) — YAML 配置解析

无外部托管服务依赖，所有组件均在本地运行。
