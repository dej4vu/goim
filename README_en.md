goim v2.1 (Modernized Live-Streaming Fork)
==============

`github.com/dej4vu/goim` is a modernized fork of `Terry-Mao/goim`, tailored for high-concurrency live-streaming room messaging and real-time push clusters.

## Features
- Lightweight, high-performance, pure Go (Go 1.23+)
- Single-key, multi-mid, room broadcast, and global broadcast messaging
- TCP and WebSocket protocols with application & keepalive heartbeats
- Short-lived HS256 JWT WS Ticket authentication with optional Redis one-time `jti` anti-replay
- Client room switching disabled by default (`disableChangeRoom = true`) to enforce server-side authorization
- End-to-end forced kick (`Kick` HTTP/gRPC -> Kafka -> `Job` -> `Comet.Kick`)
- Real-time room online counts and paginated audience listing via Redis ZSet
- Horizontally scalable `comet`, `logic`, and `job` layers backed by etcd v3, Redis, and Kafka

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

Or start each service manually:
```bash
nohup target/logic -conf=target/logic.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 > target/logic.log 2>&1 &
nohup target/comet -conf=target/comet.toml -region=sh -zone=sh001 -deploy.env=dev -weight=10 -addrs=127.0.0.1 -debug=true > target/comet.log 2>&1 &
nohup target/job -conf=target/job.toml -region=sh -zone=sh001 -deploy.env=dev > target/job.log 2>&1 &
```

### 3. Regenerate Protobuf / gRPC
```bash
make proto
```

## Configuration
See the commented example TOML files:
- `cmd/logic/logic-example.toml` (etcd, WS Ticket auth, HTTP `authToken`, Kafka, Redis)
- `cmd/comet/comet-example.toml` (etcd, TCP/WebSocket bindings, `disableChangeRoom`, buckets)
- `cmd/job/job-example.toml` (etcd, Kafka consumer group)

Running `make build` copies these example files to `target/*.toml`.

## Cluster Components
- **comet**: Stateful edge connection layer (TCP/WebSocket) and room fan-out; registers itself in etcd (`{prefix}/{env}/{zone}/comet/{serverID}`).
- **logic**: Stateless HTTP/gRPC control plane; handles authentication, routing updates, online stats, push/kick enqueueing, and registers in etcd (`{prefix}/{env}/{zone}/logic/{serverID}`).
- **job**: Consumes push/kick messages from Kafka and fans them out over gRPC to all active `comet` nodes watched from etcd.
- **Redis**: Stores connection routing (`mid <-> key <-> server`), room online counts, room audience ZSets (`room_aud_{roomID}`), and one-time ticket `jti` keys.
- **etcd v3**: Service registry and discovery for `logic` and `comet`.
- **Kafka**: Asynchronous message bus between `logic` and `job`.

## Documentation
- [Main README](./README.md) | [中文说明](./README_cn.md)
- [HTTP Push / Kick / Online API](./docs/en/push.md)
- [Comet Client Protocol](./docs/en/proto.md)
- [Protocol Diagram](./docs/protocol.png)
- [Benchmark Report](./docs/benchmark_en.md)

## Examples
- WebSocket: [WebSocket Client Demo](./examples/javascript)
- Android: [Android SDK](https://github.com/roamdy/goim-sdk)
- iOS: [iOS SDK](https://github.com/roamdy/goim-oc-sdk)

## License
goim is distributed under the terms of the MIT License.
