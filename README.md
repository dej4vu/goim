goim v2.1 (Modernized Live-Streaming Fork)
==============

Forked from `Terry-Mao/goim` and modernized for high-concurrency live-streaming room messaging.

## What Changed in This Fork

### Milestone 1: Dependency & Infrastructure Modernization
- **Go 1.23+ & Modern gRPC/Protobuf**: Regenerated `api/*` with `google.golang.org/protobuf` and `google.golang.org/grpc` (`protoc-gen-go` + `protoc-gen-go-grpc`), using `grpc.NewClient` and `round_robin` service config.
- **etcd v3 Registry (`internal/registry/etcd`)**: Completely replaced deprecated `bilibili/discovery` with `go.etcd.io/etcd/client/v3` (`naming/endpoints` + `naming/resolver`).
  - Key layout: `{prefix}/{env}/{zone}/logic/{serverID}` and `{prefix}/{env}/{zone}/comet/{serverID}`
  - Automatic lease keepalive & backoff re-registration on disconnect, graceful deregister + lease revoke on `SIGTERM/SIGINT`
  - Static topology only in etcd (no high-frequency online-count metadata writes); online stats stay in Redis
  - Fixed `job.cometServers` and `logic.roomCount/nodes` concurrency data races
- **Kafka (`segmentio/kafka-go`)**: Replaced archived `bsm/sarama-cluster` and `sarama.v1` with `kafka.Writer` (hash partitioner, `10ms` batch timeout) and `kafka.Reader` (low-latency consumer group).

### Milestone 2: Live-Streaming Security & Operations
- **WS Ticket Authentication (`internal/logic/auth`)**: When `[auth] mode = "ticket"` is enabled in `logic.toml`, `Logic.Connect` verifies HS256 JWT tickets signed by the business backend (`mid`, `room_id`, `exp`, optional `jti`, `session`, `accepts`) and supports optional Redis one-time `jti` anti-replay (`oneTime = true`).
- **Disable Client Room Switching**: `[protocol] disableChangeRoom = true` (default) rejects `OpChangeRoom` on `Comet` so clients cannot bypass room ticket/ban checks; switching rooms requires reconnecting with a new WS ticket.
- **Force Kick (`Kick` RPC & HTTP API)**:
  - `POST /goim/kick/mids?mids=1001&reason=banned`
  - `POST /goim/kick/keys?keys=<connKey>&reason=banned`
  - Removes Redis routing & audience entries immediately, dispatches `PushMsg_KICK` via Kafka -> `Job` -> `Comet.Kick`, detaches the channel from its room immediately, flushes an optional `OpDisconnectReply` notice, and closes the connection cleanly without deadlock.
- **Internal HTTP Auth & Health Check**: Set `[httpServer] authToken` to protect all `/goim/*` endpoints via `X-Goim-Token` or `Authorization: Bearer <token>`; `GET /healthz` is exposed for probes.
- **Room Online Audience Set**: Connection lifecycle (`Connect` / `Heartbeat` / `Disconnect` / `Kick`) maintains Redis ZSet `room_aud_{roomID}` (`mid -> lastSeenUnix`), queryable via `GET /goim/online/room/audiences?type=live&room=10001&offset=0&limit=50`.

## Architecture
![arch](./docs/arch.png)

## Quick Start

### 1. Start Local Dependencies (etcd, Redis, Kafka)
```bash
docker compose up -d
```

### 2. Build & Run
```bash
make build
make run
make stop
```

Or run each service manually:
```bash
nohup target/logic -conf=target/logic.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 > target/logic.log 2>&1 &
nohup target/comet -conf=target/comet.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 -addrs=127.0.0.1 -debug=true > target/comet.log 2>&1 &
nohup target/job -conf=target/job.toml -region=sh -zone=sh001 -deploy.env=dev > target/job.log 2>&1 &
```

### 3. Regenerate Protobuf / gRPC
```bash
make proto
```

### Environment
```bash
# env
export REGION=sh
export ZONE=sh001
export DEPLOY_ENV=dev

# supervisor
environment=REGION=sh,ZONE=sh001,DEPLOY_ENV=dev

# go flags
-region=sh -zone=sh001 -deploy.env=dev
```

### Configuration
See comments in `cmd/comet/comet-example.toml`, `cmd/logic/logic-example.toml`, and `cmd/job/job-example.toml` (copied to `target/*.toml` on `make build`).

### Dependencies
- [Go 1.23+](https://go.dev/dl/)
- [etcd v3](https://etcd.io/)
- [Redis](https://redis.io/)
- [Apache Kafka](https://kafka.apache.org/quickstart)

## Documentation
- [中文说明](./README_cn.md)
- [English README](./README_en.md)
- [HTTP Push / Kick / Online API (EN)](./docs/en/push.md) | [中文](./docs/push.md)
- [Comet Client Protocol (EN)](./docs/en/proto.md) | [中文](./docs/proto.md)
- [Protocol Diagram](./docs/protocol.png)

## Examples
- WebSocket: [WebSocket Client Demo](./examples/javascript)
- Android: [Android SDK](https://github.com/roamdy/goim-sdk)
- iOS: [iOS SDK](https://github.com/roamdy/goim-oc-sdk)

## Benchmark
![benchmark](./docs/benchmark.jpg)

### Benchmark Server
| CPU | Memory | OS | Instance |
| :---- | :---- | :---- | :---- |
| Intel(R) Xeon(R) CPU E5-2630 v2 @ 2.60GHz  | DDR3 32GB | Debian GNU/Linux 8 | 1 |

### Benchmark Case
* Online: 1,000,000
* Duration: 15min
* Push Speed: 40/s (broadcast room)
* Push Message: {"test":1}
* Received calc mode: 1s per times, total 30 times

### Benchmark Resource
* CPU: 2000%~2300%
* Memory: 14GB
* GC Pause: 504ms
* Network: Incoming(450MBit/s), Outgoing(4.39GBit/s)

### Benchmark Result
* Received: 35,900,000/s

[中文](./docs/benchmark_cn.md)

[English](./docs/benchmark_en.md)

## LICENSE
goim is distributed under the terms of the MIT License.
