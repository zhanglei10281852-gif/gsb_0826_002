# odysseus-proxy

本地运行的高可靠反向代理：HTTP 与 WebSocket 请求按配置转发到不同上游，
内置**按上游目标隔离的熔断器**、**流式转发**、**安全重试**、**动态目标解析与有界回收**
和**优雅停机**。零运行时依赖，仅使用 Node.js 标准库，不依赖任何外部托管服务。

## 运行要求

- Node.js >= 18（开发/测试使用 Node 22）
- 无 npm 依赖，`npm install` 不需要安装任何包

## 快速开始

```bash
# 使用示例配置启动
node bin/proxy.js --config examples/proxy.config.json

# 或使用默认路径 ./proxy.config.json / 环境变量 ODYSSEUS_CONFIG
node bin/proxy.js
npm start
```

启动后：

- 代理监听 `http://127.0.0.1:8080`
- 状态观测：`GET http://127.0.0.1:8080/_proxy/status`
- 健康检查：`GET http://127.0.0.1:8080/_proxy/health`

停止服务：发送 `SIGTERM` / `SIGINT`（Windows 为 `SIGBREAK`），代理会停止接收新连接、
排空在途请求，超过排水窗口后强制关闭。

## 配置说明

配置为 JSON 文件，字段如下（完整示例见 [examples/proxy.config.json](examples/proxy.config.json)）：

```json
{
  "listen": { "host": "127.0.0.1", "port": 8080 },
  "adminPath": "/_proxy",
  "logLevel": "info",
  "routes": [
    { "type": "static", "host": "api.example.local", "pathPrefix": "/", "target": "http://127.0.0.1:9001" },
    { "type": "static", "pathPrefix": "/users", "target": "http://127.0.0.1:9002", "stripPrefix": false },
    { "type": "dynamic", "pathPrefix": "/__up/", "loopbackOnly": true }
  ],
  "circuitBreaker": {
    "failureThreshold": 5,
    "openCooldownMs": 10000,
    "idleTtlMs": 120000,
    "sweepIntervalMs": 30000
  },
  "retry": { "maxAttempts": 2, "methods": ["GET", "HEAD", "OPTIONS"], "maxBodyBufferBytes": 65536 },
  "timeouts": { "connectMs": 5000, "headersMs": 15000, "idleMs": 60000 },
  "shutdown": { "drainMs": 10000 }
}
```

| 字段 | 说明 |
| --- | --- |
| `listen` | 监听地址，`{host, port}` 或 `"host:port"` 字符串，`port: 0` 表示随机端口 |
| `adminPath` | 管理接口前缀（`/status`、`/health`），优先于业务路由 |
| `logLevel` | `error` / `warn` / `info` / `debug` |
| `routes` | 路由表，按顺序匹配，见下 |
| `circuitBreaker.failureThreshold` | 同一目标连续失败达到该次数即进入隔离 |
| `circuitBreaker.openCooldownMs` | 隔离冷却时长，冷却结束后进入半开 |
| `circuitBreaker.idleTtlMs` | 目标状态空闲超过该时长会被回收（动态目标有界内存） |
| `circuitBreaker.sweepIntervalMs` | 空闲回收扫描周期 |
| `retry.maxAttempts` | 最大尝试次数（含首次），仅对可安全重放的请求生效 |
| `retry.methods` | 允许自动重试的 HTTP 方法（默认仅幂等安全方法） |
| `retry.maxBodyBufferBytes` | 允许缓冲重放的最大请求体；超过则流式转发且不重试 |
| `timeouts.connectMs` | 上游连接超时 |
| `timeouts.headersMs` | 等待上游响应头超时（也是隧道握手超时） |
| `timeouts.idleMs` | 响应/隧道建立后，连接空闲超时 |
| `shutdown.drainMs` | 优雅停机排水窗口，超时后强制关闭 |

配置在每次启动时从文件读取，**服务重启后同一份配置继续可用**；配置错误会在启动时
聚合报错并以非零码退出。

### 路由规则

**静态路由 `type: "static"`**

- `host`（可选）：按请求 `Host` 头匹配（忽略端口后缀）；不填表示匹配任意主机。
- `pathPrefix`：按路径前缀匹配（按 `/` 边界，不会把 `/api` 匹配到 `/apix`）。
- `target`：上游基地址，必须显式包含协议、主机和端口（`http://` / `https://`）。
- `stripPrefix`：转发前是否剥离 `pathPrefix`，默认保留完整路径。
- 转发时自动追加 `X-Forwarded-For` / `X-Forwarded-Host` / `X-Forwarded-Proto` / `Via`，
  并改写 `Host` 为上游地址。

**动态路由 `type: "dynamic"`**

目标在**运行时从请求路径中解析**：路径形如
`/<pathPrefix>/<host:port>/<剩余路径>`，例如

```
GET http://localhost:8080/__up/127.0.0.1:9001/v1/items?x=1
→ 转发到 http://127.0.0.1:9001/v1/items?x=1
```

- 每个解析出的目标独立维护熔断状态；动态目标长期空闲后自动回收。
- `loopbackOnly: true`（默认）只允许回环地址，避免被当成开放代理。

## 可靠性语义

### 熔断（按目标隔离）

每个**实际解析出的上游目标**（origin）独立维护状态机：

- `closed`：正常放行；连续失败（连接失败、超时、5xx、隧道中断）计数达到
  `failureThreshold` 后转为 `open`。
- `open`：**不拨号**，对新流量快速返回 `503`，携带 `Retry-After` 响应头和包含
  `retryAfterMs` 的 JSON 提示体；WebSocket 升级请求返回原始 `503` 响应。
- 冷却（`openCooldownMs`）结束后进入 `half-open`：**同一时刻只允许 1 个探测请求**，
  其余并发请求继续被快速拒绝；探测成功 → 恢复 `closed`，探测失败 → 立即回到 `open`
  并重置冷却。
- 一个目标故障**不影响**其他目标；目标状态互不共享。

### 流式转发与重试边界

- 请求体、响应体均通过管道**边收边发**，不会为了重试整体缓存大文件。
- 仅当以下条件**全部满足**才会自动重试：
  1. 上游**尚未开始返回响应**（未收到响应头）；
  2. 请求方法在 `retry.methods` 中（默认仅 `GET/HEAD/OPTIONS`，避免重复提交）；
  3. 请求体可安全重放：无请求体，或 `Content-Length` 已知且不超过
     `retry.maxBodyBufferBytes`（小请求体整体缓冲后重放）。
- 大请求体、分块请求体直接流式发出，**绝不重试**，杜绝重复发送请求体；
- 响应已开始返回后中断：原样中断，不重试、不伪造响应。

### 取消、超时与资源释放

- 调用方取消（连接关闭/请求中断）：立即销毁上游连接；
- 上游连接超时 / 响应头超时 / 空闲超时：按 `504`/`502` 返回并释放两端资源；
- WebSocket 为 TCP 隧道：握手阶段失败返回 `502/504/503`，握手成功后双向管道直转，
  任一端关闭都同步释放另一端；
- 半上传状态下上游失败：排空客户端已在途的请求体后再关闭连接，保证错误响应可达。

### 优雅停机

收到停机信号后：立即 `server.close()` 停止接收新 TCP 连接 → 关闭空闲 keep-alive
连接 → 在途请求/隧道在 `shutdown.drainMs` 窗口内继续排空 → 窗口用尽后强制销毁全部
连接并退出。停机期间新请求/升级请求得到 `503` + `Retry-After`。

## 状态观测接口

`GET <adminPath>/status` 返回（所有时间戳为 epoch ms）：

```json
{
  "service": "odysseus-proxy",
  "state": "ready",
  "uptimeMs": 1234,
  "listen": "127.0.0.1:8080",
  "inFlight": 0,
  "openConnections": 3,
  "targetCount": 2,
  "targets": {
    "http://127.0.0.1:9001": {
      "state": "open",
      "consecutiveFailures": 5,
      "failureThreshold": 5,
      "inFlight": 0,
      "probeInFlight": false,
      "retryAfterMs": 8210,
      "retryAfterSec": 9,
      "totals": { "requests": 12, "successes": 7, "failures": 5, "rejected": 3, "probes": 1 },
      "createdAt": 1787681000000,
      "lastUsedAt": 1787681440000,
      "lastStateChangeAt": 1787681434000
    }
  }
}
```

`GET <adminPath>/health`：就绪返回 `200 {"ok":true,"state":"ready"}`，
停机中返回 `503`。

## 测试

全部为**真实本地组件**测试：代理在随机端口启动，上游是本地真实 HTTP/WebSocket
服务（无外部依赖，WebSocket 服务端/客户端均用标准库实现 RFC 6455 子集）。

```bash
npm test
# 等价于
node --test test/routing.test.js test/streaming.test.js test/websocket.test.js \
  test/breaker.test.js test/retry.test.js test/reclaim.test.js test/shutdown.test.js
```

覆盖点：

| 测试文件 | 覆盖内容 |
| --- | --- |
| `test/routing.test.js` | 静态 host/path 路由、动态运行时目标解析、`X-Forwarded-*`、观测接口 |
| `test/streaming.test.js` | 8MB 响应流式转发与哈希校验、慢速消费者背压、SSE 逐块到达、4MB 上传流式管道、调用方取消释放上游 |
| `test/websocket.test.js` | WS 静态/动态建链、双向回声、1MB 大消息帧重组、客户端断链释放上游、升级失败状态码透传、熔断后 `503` 快速拒绝 |
| `test/breaker.test.js` | 阈值打开与 `Retry-After`、冷却后**并发半开仅 1 个探测**、探测失败重新隔离/成功恢复、多目标（含动态）互不影响 |
| `test/retry.test.js` | 连接失败 GET 自动重试成功、超时重试后 `504`、响应中途中断不重试、POST 流式体绝不重试、幂等方法小体重放、超阈值大请求体不重试 |
| `test/reclaim.test.js` | 动态/静态目标空闲超 TTL 后有界回收、回收后重建 |
| `test/shutdown.test.js` | 在途流排水完成后退出、排水超时强制关闭 WS/长连接、CLI 子进程信号退出与**同配置重启复用** |

## 代码结构

- [src/config.js](src/config.js)：配置加载、默认值合并与校验
- [src/router.js](src/router.js)：静态/动态路由匹配与运行时目标解析
- [src/breaker.js](src/breaker.js)：熔断器状态机、目标注册表与空闲回收
- [src/proxy.js](src/proxy.js)：HTTP 流式转发、重试边界、超时/取消处理
- [src/ws.js](src/ws.js)：WebSocket 隧道（握手转发 + 双向管道）
- [src/server.js](src/server.js)：服务器装配、管理接口、连接追踪、优雅停机
- [bin/proxy.js](bin/proxy.js)：CLI 入口与信号处理
