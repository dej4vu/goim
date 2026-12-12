goim v2.1（直播房间消息现代化 Fork）
==============

本项目从 `Terry-Mao/goim` fork，面向高并发直播房间消息场景进行了依赖现代化与安全/运维能力改造，Go 模块路径为 `github.com/dej4vu/goim`。

## 本次 Fork 主要改动

### 里程碑 1：依赖与基础设施现代化
- **Go 1.23+ 与现代 gRPC/Protobuf**：使用 `google.golang.org/protobuf` 与 `google.golang.org/grpc`（`protoc-gen-go` + `protoc-gen-go-grpc`）重新生成 `api/*`，客户端统一采用 `grpc.NewClient` 与 `round_robin` 负载均衡。
- **etcd v3 服务注册与发现（`internal/registry/etcd`）**：完全替换已归档的 `bilibili/discovery`，基于 `go.etcd.io/etcd/client/v3`（`naming/endpoints` + `naming/resolver`）实现：
  - Key 布局：`{prefix}/{env}/{zone}/logic/{serverID}` 与 `{prefix}/{env}/{zone}/comet/{serverID}`
  - 支持租约自动续租、断连退避重注册，以及 `SIGTERM/SIGINT` 下的优雅摘除与 Lease 撤销
  - etcd 仅保存静态拓扑信息（不做高频在线人数写入），在线路由与统计保存在 Redis
  - 修复 `job.cometServers` 与 `logic.roomCount/nodes` 并发数据竞态
- **Kafka 客户端（`segmentio/kafka-go`）**：替换已归档的 `bsm/sarama-cluster` 与 `sarama.v1`，采用低延迟配置的 `kafka.Writer`（哈希分区、`10ms` 批量超时）与 `kafka.Reader` 消费组。

### 里程碑 2：直播安全与运维能力
- **WS Ticket 鉴权（`internal/logic/auth`）**：在 `logic.toml` 中配置 `[auth] mode = "ticket"` 后，`Logic.Connect` 校验业务后端签发的 HS256 JWT Ticket（`mid`、`room_id`、`exp`，可选 `jti`、`session`、`accepts`），并支持基于 Redis 的一次性 `jti` 防重放（`oneTime = true`）。
- **默认禁止客户端自行切房**：`comet.toml` 中 `[protocol] disableChangeRoom = true`（默认开启）会拒绝 `OpChangeRoom`，防止绕过房间权限/封禁校验；切房需重新获取 WS Ticket 建立连接。
- **全链路强制踢人（`Kick` RPC 与 HTTP API）**：
  - `POST /goim/kick/mids?mids=1001&reason=banned`
  - `POST /goim/kick/keys?keys=<connKey>&reason=banned`
  - 立即清理 Redis 路由与房间观众集合，经由 Kafka `PushMsg_KICK` -> `Job` -> `Comet.Kick` 摘除房间订阅、按需下发 `OpDisconnectReply` 通知并无死锁关闭连接。
- **内网 HTTP 鉴权与健康检查**：配置 `[httpServer] authToken` 后，所有 `/goim/*` 接口通过 `X-Goim-Token` 或 `Authorization: Bearer <token>` 校验；`GET /healthz` 供探活使用。
- **房间在线观众列表**：连接生命周期（`Connect` / `Heartbeat` / `Disconnect` / `Kick`）维护 Redis ZSet `room_aud_{roomID}`（`mid -> lastSeenUnix`），可通过 `GET /goim/online/room/audiences?type=live&room=10001&offset=0&limit=50` 分页查询。

## 架构图
![arch](./docs/arch.png)

## 快速开始

### 1. 启动本地依赖（etcd、Redis、Kafka）
```bash
docker compose up -d
```

### 2. 编译与运行
```bash
make build
make run
make stop
```

也可以手动分别启动三个组件：
```bash
nohup target/logic -conf=target/logic.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 > target/logic.log 2>&1 &
nohup target/comet -conf=target/comet.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 -addrs=127.0.0.1 -debug=true > target/comet.log 2>&1 &
nohup target/job -conf=target/job.toml -region=sh -zone=sh001 -deploy.env=dev > target/job.log 2>&1 &
```

### 3. 重新生成 Protobuf / gRPC 代码
```bash
make proto
```

### 环境变量与启动参数
```bash
# 环境变量
export REGION=sh
export ZONE=sh001
export DEPLOY_ENV=dev

# supervisor
environment=REGION=sh,ZONE=sh001,DEPLOY_ENV=dev

# 命令行参数
-region=sh -zone=sh001 -deploy.env=dev
```

### 配置文件
详细配置项说明请查看：
- `cmd/logic/logic-example.toml`（etcd、WS Ticket 鉴权、HTTP authToken、Kafka、Redis 等）
- `cmd/comet/comet-example.toml`（etcd、TCP/WebSocket 监听、`disableChangeRoom`、Bucket 等）
- `cmd/job/job-example.toml`（etcd、Kafka 消费组等）

执行 `make build` 会将上述示例配置复制到 `target/` 目录。

### 依赖组件
- [Go 1.23+](https://go.dev/dl/)
- [etcd v3](https://etcd.io/)
- [Redis](https://redis.io/)
- [Apache Kafka](https://kafka.apache.org/quickstart)

## 集群部署说明
- **comet**：长连接接入层，负责 TCP / WebSocket 连接与房间扇出。每个节点通过唯一 hostname/serverID 注册到 etcd，前端可通过 LVS / SLB / DNS 负载均衡接入。
- **logic**：无状态逻辑与 HTTP/gRPC 控制层，可水平扩展，自动注册到 etcd；HTTP 接口前置 Nginx / 内网网关即可。
- **job**：消费 Kafka 推送与踢人消息，通过 etcd watch 发现所有 `comet` 节点并建立 gRPC 长连接扇出；可根据 Kafka partition 数量水平扩展。
- **Redis**：保存用户/连接路由映射（`mid <-> key <-> server`）、房间在线统计、房间观众 ZSet 以及一次性 Ticket `jti` 防重放记录（已替代早期 v1 的 `router` 组件）。
- **etcd**：承担 `logic` 与 `comet` 节点的注册与发现。
- **Kafka**：承载 `logic -> job` 的异步推送与踢人消息队列。

## 文档
- [English README](./README.md)
- [HTTP 推送 / 踢人 / 在线查询接口文档](./docs/push.md)
- [Comet 客户端通讯协议文档](./docs/proto.md)
- [协议格式示意图](./docs/protocol.png)
- [压测报告（中文）](./docs/benchmark_cn.md) | [English](./docs/benchmark_en.md)

## 示例
- WebSocket：[WebSocket Client Demo](./examples/javascript)
- Android：[Android SDK](https://github.com/roamdy/goim-sdk)
- iOS：[iOS SDK](https://github.com/roamdy/goim-oc-sdk)

## 开源协议
goim 使用 MIT License 发布。
