# 全量重构实现详解（Gin + WebSocket + MySQL + Redis + RabbitMQ）

本文档面向项目维护者，详细说明这次重构“为什么这么做、代码怎么组织、链路如何流转、如何运行与验证”。

## 1. 重构目标与原则

### 1.1 目标

- HTTP 只做登录/注册/登出与调度。
- 聊天消息全部走 WebSocket。
- MySQL 负责最终持久化。
- Redis 负责在线路由和负载缓存。
- RabbitMQ 负责聊天节点到写库节点的异步解耦。
- 使用雪花算法生成全局 `msg_id`。
- 引入调度器，按节点负载加权选择连接目标。
- 节点间 N^2 全互联，跨服群聊按“目标节点单次投递 + 目标节点本地扇出”。

### 1.2 设计原则

- **职责分离**：接入调度、聊天转发、持久化写库解耦为三类进程。
- **消息可追踪**：每条消息都有 `msg_id` / `trace_id`。
- **最终一致**：聊天路径优先实时，落库走异步队列。
- **幂等优先**：writer 侧按 `msg_id` 去重，避免重复写。

## 2. 代码结构与模块职责

### 2.1 可执行入口

- `cmd/scheduler/main.go`
  - 对外提供登录注册与负载查询。
  - 周期采集各 chatnode 负载，按权重算分并选节点。
- `cmd/chatnode/main.go`
  - 提供 WebSocket 连接与消息路由。
  - 处理本机在线用户消息投递。
  - 处理跨服转发与群聊扇出。
  - 发布写库事件到 RabbitMQ。
- `cmd/writer/main.go`
  - 消费 RabbitMQ 持久化事件。
  - 幂等写入 MySQL。

### 2.2 业务层

- `internal/app/auth`
  - 登录注册登出、token 校验。
- `internal/app/scheduler`
  - 负载采集、加权评分、节点选择、HTTP API。
- `internal/app/chat`
  - WS 握手、单聊/群聊处理、跨服转发、回 ACK、负载快照。
- `internal/app/writer`
  - 事件消费和落库编排。
- `internal/app/cluster`
  - 节点 mesh 的抽象基础（节点列表/寻址）。

### 2.3 基础设施层

- `internal/infra/mysql`
  - DB 连接、迁移、写库幂等接口。
- `internal/infra/redis`
  - 在线路由、节点负载缓存接口。
- `internal/infra/rabbitmq`
  - RabbitMQ 连接、发布、消费封装。
- `internal/pkg/snowflake`
  - 全局消息 ID 生成器。
- `internal/config`
  - 环境变量配置加载与默认值。

## 3. 关键链路详解

## 3.1 注册/登录链路（HTTP）

1. 客户端请求 `scheduler` 的 `POST /register`。
2. `auth` 将用户写入 MySQL 用户表。
3. 客户端请求 `POST /login`。
4. `auth` 校验账号密码并签发 token。
5. `scheduler` 根据当前节点负载分选择目标 node。
6. 返回 `user_id + token + node_id + ws_endpoint`。

输出结果：客户端知道下一步应连接哪个 chatnode。

## 3.2 WebSocket 握手与在线路由

1. 客户端连接 `GET /ws?user_id=<uid>&token=<token>`。
2. chatnode 调用 `auth.ValidateToken` 校验。
3. 握手成功后，在内存会话表保存连接。
4. 向 Redis 写入 `user:{uid}:online -> nodeId`。
5. 后续消息路由优先根据 Redis 查目标用户所在节点。

## 3.3 单聊链路（跨服）

1. 发送方通过 WS 发送 `single_message`。
2. chatnode 生成 `msg_id`（如缺失）并补齐 `trace_id`。
3. 先发布 RabbitMQ 持久化事件（异步写库）。
4. 尝试本机投递目标用户：
   - 如果目标用户在线于本机，直接入目标会话队列。
   - 如果不在本机，读 Redis 路由得到目标 node。
5. 调用目标节点 `POST /internal/forward`，实现跨服转发。
6. 发送方收到 ACK（基础投递确认）。

## 3.4 群聊链路（跨服“单次投递”）

1. 发送方发 `group_message`。
2. chatnode 查询群成员。
3. 按成员当前在线节点分组：`nodeId -> []userId`。
4. 本机成员直接扇出投递。
5. 远端成员对每个目标 node 发 **一次** `POST /internal/group_fanout`。
6. 目标 node 对本机在线成员本地扇出。
7. RabbitMQ 事件中附带 recipients，writer 写入回执表。

关键点：源节点不会逐用户跨服发送，而是按节点聚合后单次发送。

## 3.5 写库链路（RabbitMQ -> writer -> MySQL）

1. chatnode 发布 `PersistEvent` 到交换机/队列。
2. writer 消费事件并构建持久化模型。
3. 以 `msg_id` 幂等写入 `messages`。
4. 更新 `conversations` 的最后消息。
5. 为 recipients 幂等写入 `message_receipts`。

这条链路将聊天实时性与数据库 I/O 解耦，降低 chatnode 阻塞风险。

## 3.6 负载采集与调度

1. 每个 chatnode 暴露 `GET /internal/load`：
   - connections
   - tps
   - queue_depth
   - cpu_percent（当前可继续扩展真实采样）
   - mem_mb
2. scheduler 周期拉取并归一化。
3. 使用加权公式计算分数：
   - `score = w1*connNorm + w2*tpsNorm + w3*queueNorm + w4*cpuNorm`
4. 登录时选择最小 score 的节点返回给客户端。
5. 评分写入 Redis `node:{nodeId}:load`，用于外部观测或扩展策略。

## 4. 数据模型说明

### 4.1 业务基础表（沿用并迁移）

- 用户、token、好友、群、群成员等基础实体。

### 4.2 新增核心表

- `messages`
  - 主键自增，`msg_id` 唯一，保存事件类型/收发方/payload/timestamp。
- `conversations`
  - 会话聚合信息，记录最后消息。
- `message_receipts`
  - `(msg_id, user_id)` 唯一，标识投递/送达状态。

### 4.3 幂等保障

- 重复消费同一 `msg_id` 不会重复插入主消息。
- 同一用户同一消息回执不会重复插入。

## 5. 配置与部署

## 5.1 环境变量配置

请参考 `internal/config/config.go`，重点包括：

- 基础设施：`MYSQL_DSN`、`REDIS_ADDR`、`RABBITMQ_URL`
- 节点：`CHAT_NODE_ID`、`CHAT_NODE_ADDR`、`CHAT_PEERS`
- 调度：`CHAT_NODES`、`SCHEDULER_LOAD_INTERVAL_SEC`、`LOAD_W_*`
- 协议：`WS_PATH`、`CHAT_INTERNAL_KEY`
- ID：`SNOWFLAKE_NODE_ID`

## 5.2 Docker 部署

使用：

- `deploy/docker-compose.distributed.yml`
- `Dockerfile.scheduler`
- `Dockerfile.chatnode`
- `Dockerfile.writer`

启动：

```bash
docker compose -f deploy/docker-compose.distributed.yml up -d --build
```

停止：

```bash
docker compose -f deploy/docker-compose.distributed.yml down
```

## 6. 运行验证步骤（建议按顺序）

1. `curl` 调用 `POST /register` 创建用户 A/B。
2. `curl` 调用 `POST /login`，拿 `token + ws_endpoint`。
3. 两个用户分别连 WS。
4. 发送单聊消息，验证目标收到。
5. 创建群并加成员后发群聊，验证跨服投递行为。
6. 查询 `GET /nodes/load`，确认负载评分在更新。
7. 检查 MySQL `messages` 与 `message_receipts` 是否写入。

## 7. 压测与故障演练

### 7.1 压测

脚本：`scripts/loadtest_k6.js`

```bash
k6 run scripts/loadtest_k6.js -e SCHEDULER=http://127.0.0.1:8080
```

建议关注：

- 登录接口延迟 P95
- 错误率
- 节点分数变化趋势

### 7.2 故障演练

脚本：`scripts/fault_drill.sh`

```bash
bash scripts/fault_drill.sh
```

脚本会拉起环境、停掉一个 chatnode、检查调度数据并恢复节点。

## 8. 关键实现取舍

- **为什么聊天节点不直接写库**：避免高并发下 DB 抖动影响消息实时收发。
- **为什么 Redis 存在线路由**：支持跨节点快速定位用户所在服务器。
- **为什么 N^2 互联**：实现简单，适合中小规模节点；后续可演进中继拓扑。
- **为什么按节点聚合群聊跨服**：减少跨服请求数量，降低网络与序列化开销。

## 9. 已知边界与后续建议

- 目前 ACK 以基础确认为主，可继续增强为“客户端业务确认 ACK + 重投状态机”。
- `cpu_percent` 还可替换为真实系统采样指标。
- RabbitMQ 可增加死信队列与延迟重试策略。
- 可补充 Prometheus 指标与告警，形成生产级可观测性。

## 10. 附录：常用排查命令

```bash
# 查看容器
docker compose -f deploy/docker-compose.distributed.yml ps

# 查看日志
docker compose -f deploy/docker-compose.distributed.yml logs -f scheduler
docker compose -f deploy/docker-compose.distributed.yml logs -f chatnode1
docker compose -f deploy/docker-compose.distributed.yml logs -f writer

# 查看节点负载
curl -s http://127.0.0.1:8080/nodes/load
```

---

如需继续扩展，可先从“客户端 ACK 完整闭环”和“消息重试与死信策略”开始，这两块对可靠性提升最明显。
