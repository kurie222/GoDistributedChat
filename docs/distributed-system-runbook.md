# 分布式聊天系统运行手册（Gin + WS + MySQL + Redis + RabbitMQ）

本文档用于落地和验收当前“全量重构后”的系统，覆盖架构说明、接口协议、配置项、部署、压测、故障演练和验收标准。

## 1. 系统架构总览

```mermaid
flowchart LR
client[Client]
scheduler[Scheduler]
chatA[ChatNodeA]
chatB[ChatNodeB]
redis[(Redis)]
rabbit[(RabbitMQ)]
writerA[WriterNodeA]
mysql[(MySQL)]

client -->|"HTTP login/register/logout"| scheduler
client -->|"WebSocket chat"| chatA
client -->|"WebSocket chat"| chatB
scheduler -->|"select node by weighted load"| chatA
scheduler -->|"select node by weighted load"| chatB
chatA <--> chatB
chatA -->|"user route + node load"| redis
chatB -->|"user route + node load"| redis
chatA -->|"publish persist event"| rabbit
chatB -->|"publish persist event"| rabbit
rabbit --> writerA
writerA --> mysql
```

关键约束：

- 登录、注册、登出只走 HTTP。
- 聊天消息只走 WebSocket。
- 跨服群聊由源节点对目标节点“单次投递”，目标节点本地扇出给本机在线成员。
- 聊天节点不直接写消息库，只发 RabbitMQ 事件，由 writer 集群异步写 MySQL。
- Redis 既做在线路由，也做节点负载缓存。

## 2. 代码入口与目录

- 调度器：`cmd/scheduler/main.go`
- 聊天节点：`cmd/chatnode/main.go`
- 写库节点：`cmd/writer/main.go`
- 鉴权服务：`internal/app/auth`
- 聊天路由与 WS：`internal/app/chat`
- 负载采集与调度：`internal/app/scheduler`
- 消息写库消费：`internal/app/writer`
- 基础设施层：`internal/infra/mysql`、`internal/infra/redis`、`internal/infra/rabbitmq`
- 全局消息 ID：`internal/pkg/snowflake`

## 3. 配置项说明（环境变量）

### 3.1 通用配置

- `MYSQL_DSN`：MySQL 连接串
- `REDIS_ADDR`：Redis 地址
- `REDIS_PASSWORD`：Redis 密码（无密码可空）
- `REDIS_DB`：Redis DB 库编号
- `RABBITMQ_URL`：RabbitMQ 地址
- `RABBITMQ_EXCHANGE`：消息交换机名（默认 `chat.events`）
- `RABBITMQ_QUEUE`：写库消费队列（默认 `chat.persist.queue`）
- `SNOWFLAKE_NODE_ID`：雪花节点号（每个 chatnode 必须唯一）
- `WS_PATH`：WebSocket 路径（默认 `/ws`）

### 3.2 scheduler 配置

- `SCHEDULER_ADDR`：监听地址（默认 `:8080`）
- `CHAT_NODES`：节点清单，格式 `node-1=http://host:port,node-2=http://host:port`
- `SCHEDULER_LOAD_INTERVAL_SEC`：负载拉取周期（秒）
- `LOAD_W_CONN`：连接数权重
- `LOAD_W_TPS`：吞吐权重
- `LOAD_W_QUEUE`：队列积压权重
- `LOAD_W_CPU`：CPU 权重

### 3.3 chatnode 配置

- `CHAT_NODE_ID`：当前节点 ID
- `CHAT_NODE_ADDR`：当前节点监听地址
- `CHAT_PEERS`：其它节点清单，格式同 `CHAT_NODES`
- `CHAT_INTERNAL_KEY`：节点间内部接口鉴权 key

## 4. HTTP 接口约定

### 4.1 调度器接口

- `POST /register`
  - 请求：`{"username":"u1","password":"123456"}`
  - 响应：`{"user_id":1}`
- `POST /login`
  - 请求：`{"username":"u1","password":"123456"}`
  - 响应：`{"user_id":1,"token":"...","node_id":"node-1","ws_endpoint":"ws://127.0.0.1:8081/ws"}`
- `POST /logout`
  - 请求：`{"user_id":1,"token":"..."}`
  - 响应：`{"ok":true}`
- `GET /nodes/load`
  - 用于查看各节点负载与评分

### 4.2 chatnode 内部接口（仅节点间调用）

- `GET /internal/load`：返回节点负载快照
- `POST /internal/forward`：单聊跨服转发
- `POST /internal/group_fanout`：群聊跨服扇出

说明：以上内部接口必须带 `X-Internal-Key`。

## 5. WebSocket 协议约定

连接方式：

- `GET /ws?user_id=<uid>&token=<token>`

消息字段（统一事件格式）：

- `event_type`：`single_message` / `group_message` / `ack`
- `msg_id`：全局唯一消息 ID（雪花算法）
- `trace_id`：链路追踪 ID（默认可等于 `msg_id`）
- `from_user`：发送方用户 ID
- `to_user`：单聊目标用户 ID
- `group_id`：群聊目标群 ID
- `payload`：业务体
- `created_at`：毫秒时间戳
- `ack`：ACK 成功标记
- `error`：错误信息

建议：客户端收到非 ACK 消息后，业务处理完成再发送 ACK（当前服务端已返回基础 ACK，可继续扩展“客户端确认 ACK”链路）。

## 6. 数据模型与幂等策略

核心表：

- `messages`：消息主表（`msg_id` 唯一）
- `conversations`：会话维度聚合
- `message_receipts`：投递回执

幂等策略：

- writer 侧按 `msg_id` 去重写入，重复事件不重复入库。
- `message_receipts` 可按 `(msg_id,user_id)` 唯一组合去重。

## 7. 一键部署与启动

### 7.1 使用 Docker Compose

```bash
docker compose -f deploy/docker-compose.distributed.yml up -d --build
```

默认启动组件：

- mysql
- redis
- rabbitmq
- scheduler
- chatnode1
- chatnode2
- writer

### 7.2 基础健康检查

```bash
curl -s http://127.0.0.1:8080/nodes/load
curl -s http://127.0.0.1:8081/health
curl -s http://127.0.0.1:8082/health
```

## 8. 功能联调流程（最小闭环）

1. 调用 `POST /register` 创建两个用户。
2. 两个用户分别调用 `POST /login`，拿到 `token + ws_endpoint`。
3. 两端分别建立 WS 连接。
4. A 给 B 发 `single_message`，观察 B 是否收到、writer 是否落库。
5. 创建群并让两个用户入群后发 `group_message`，验证跨服单次投递 + 目标节点本地扇出。
6. 查看 `GET /nodes/load`，确认评分持续刷新。

## 9. 压测方案

安装 [k6](https://k6.io/) 后执行：

```bash
k6 run scripts/loadtest_k6.js -e SCHEDULER=http://127.0.0.1:8080
```

建议验收指标（可按机器规格调整）：

- 登录接口 P95 < 200ms
- HTTP 错误率 < 1%
- scheduler 负载分更新周期满足 `SCHEDULER_LOAD_INTERVAL_SEC`

## 10. 故障演练方案

执行脚本：

```bash
bash scripts/fault_drill.sh
```

预期结果：

- 单个 chatnode 宕机时，scheduler 仍可返回有效节点负载。
- 宕机节点恢复后能重新出现在负载列表中。
- writer/scheduler/chatnode 不出现进程级崩溃。

## 11. 验收 Checklist

- 登录成功返回 `node_id` 与 `ws_endpoint`。
- WS 连接必须校验 `user_id + token`。
- Redis 在线路由键 `user:{uid}:online` 正常读写。
- 跨服单聊可达，跨服群聊按“每目标节点仅一次”转发。
- writer 消费 RabbitMQ 事件并幂等落库。
- 雪花 `msg_id` 全局唯一且单节点有序。
- `go test ./...` 全量通过。

## 12. 常见问题排查

- 登录成功但 WS 401：检查 token 是否最新（重新登录后旧 token 会失效）。
- 群消息不达：检查目标用户在线路由是否存在于 Redis，及 `CHAT_PEERS` 是否完整。
- 写库延迟高：检查 RabbitMQ 队列积压与 writer 实例数。
- 评分异常：检查 `LOAD_W_*` 权重配置和 `GET /internal/load` 返回值。

## 13. 后续增强建议

- 增加客户端 ACK 回传及消息重投状态机。
- 为 RabbitMQ 增加死信队列和重试退避策略。
- 增加 Prometheus 指标与可视化看板（QPS、投递时延、堆积长度）。
- 节点规模扩大后，将 N^2 网状互联替换为分层或中继拓扑。
