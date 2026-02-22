# GoDistributedChat

按阶段迭代的 Go 聊天系统：

- Phase1：Gin + Gorm + MySQL（注册登录 + 在线单聊 + 历史消息）
- Phase2：RocketMQ（消息异步投递）
- Phase3：Redis（会话与热点缓存）

## 快速启动

1. 复制配置：

```bash
cp configs/config.example.yaml configs/config.yaml
```

2. 启动依赖：

```bash
docker compose up -d mysql redis rmqnamesrv rmqbroker
```

3. 启动服务：

```bash
go run ./cmd/server -config configs/config.yaml
```

4. 健康检查：

```bash
curl http://127.0.0.1:8080/healthz
```

## HTTP API

- `POST /api/v1/auth/register`
- `POST /api/v1/auth/login`
- `POST /api/v1/auth/logout` (Bearer Token)
- `POST /api/v1/chat/send` (Bearer Token)
- `GET /api/v1/chat/history?peer_id=2&page=1&page_size=20` (Bearer Token)
- `GET /api/v1/ws` (Bearer Token, WebSocket)

## gRPC

默认启用 gRPC health 服务：

- 地址：`0.0.0.0:9090`
- 服务：`grpc.health.v1.Health/Check`
