## goim Logic HTTP API

### Authentication
When `[httpServer] authToken` is set to a non-empty value in `logic.toml`, all `/goim/*` endpoints require one of the following headers:
- `X-Goim-Token: <token>`
- `Authorization: Bearer <token>`

Requests with a missing or invalid token receive HTTP `401 Unauthorized`:
```json
{
    "code": -401,
    "message": "unauthorized"
}
```
`GET /healthz` does not require authentication.

### Error Codes
```
OK              = 0     // success
RequestErr      = -400  // invalid request parameters
UnauthorizedErr = -401  // unauthorized
ServerErr       = -500  // internal server error
```

### Health Check
`[GET] /healthz`

Response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "status": "ok"
    }
}
```

### Push by Keys
`[POST] /goim/push/keys`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] operation` | int32 | No | Response operation code |
| `[query] keys` | []string | No | Target connection keys (repeated query params) |
| `[body]` | []byte | No | Raw payload bytes |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Push by Mids
`[POST] /goim/push/mids`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] operation` | int32 | No | Response operation code |
| `[query] mids` | []int64 | No | Target user mids (repeated query params) |
| `[body]` | []byte | No | Raw payload bytes |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Push to Room
`[POST] /goim/push/room`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] operation` | int32 | Yes | Response operation code |
| `[query] type` | string | Yes | Room type (e.g. `live`) |
| `[query] room` | string | Yes | Room ID |
| `[body]` | []byte | No | Raw payload bytes |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Broadcast to All
`[POST] /goim/push/all`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] operation` | int32 | Yes | Response operation code |
| `[query] speed` | int32 | No | Push rate limit |
| `[body]` | []byte | No | Raw payload bytes |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Kick by Keys
`[POST] /goim/kick/keys`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] keys` | []string | Yes | Target connection keys |
| `[query] reason` | string | No | Kick reason (for logs / notice) |
| `[query] operation` | int32 | No | Notice operation sent before closing; defaults to `6` (`OpDisconnectReply`) |
| `[body]` | []byte | No | Optional disconnect notice payload |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Kick by Mids
`[POST] /goim/kick/mids`

Forcefully disconnects active connections of the given `mids`, immediately cleans up Redis routing and room audience sets, and dispatches `PushMsg_KICK` through Kafka -> `Job` -> `Comet.Kick`. Without room parameters all connections of the users are kicked (all devices); when `type` + `room` are provided only connections inside that room are kicked.

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `[query] mids` | []int64 | Yes | Target user mids |
| `[query] reason` | string | No | Kick reason (e.g. `banned`) |
| `[query] operation` | int32 | No | Notice operation sent before closing; defaults to `6` (`OpDisconnectReply`) |
| `[query] type` | string | No | Room type (e.g. `live`), used together with `room` |
| `[query] room` | string | No | Room ID; `type` is required when `room` is set |
| `[body]` | []byte | No | Optional disconnect notice payload |

Response:
```json
{
    "code": 0,
    "message": ""
}
```

### Online Top Rooms
`[GET] /goim/online/top`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `type` | string | Yes | Room type |
| `limit` | int | Yes | Top N rooms to return |

Response:
```json
{
    "code": 0,
    "message": "",
    "data": [
        {
            "room_id": "1000",
            "count": 100
        },
        {
            "room_id": "2000",
            "count": 200
        }
    ]
}
```

### Online Room Counts
`[GET] /goim/online/room`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `type` | string | Yes | Room type |
| `rooms` | []string | Yes | Room IDs |

Response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "1000": 100,
        "2000": 200
    }
}
```

### Online Room Audiences
`[GET] /goim/online/room/audiences`

Returns paginated unique online `mids` from Redis ZSet `room_aud_{type}://{room}`, ordered by most recently seen.

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `type` | string | Yes | Room type (e.g. `live`) |
| `room` | string | Yes | Room ID |
| `offset` | int | No | Pagination offset (default `0`) |
| `limit` | int | No | Page size (default `50`, max `500`) |

Response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "mids": [1002, 1001],
        "total": 2
    }
}
```

### Online Total
`[GET] /goim/online/total`

Response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "conn_count": 1,
        "ip_count": 1
    }
}
```

### Weighted Nodes
`[GET] /goim/nodes/weighted`

| Name | Type | Required | Description |
|:-----|:----:|:--------:|:------------|
| `platform` | string | No | Client platform (`web` / `android` / `ios`) |

Response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "domain": "conn.goim.io",
        "tcp_port": 3101,
        "ws_port": 3102,
        "wss_port": 3103,
        "heartbeat": 240,
        "heartbeat_max": 2,
        "nodes": [
            "127.0.0.1"
        ],
        "backoff": {
            "max_delay": 300,
            "base_delay": 3,
            "factor": 1.8,
            "jitter": 0.3
        }
    }
}
```

### Registered Comet Instances
`[GET] /goim/nodes/instances`

Returns the current snapshot of `comet` instances discovered from etcd v3:

Response:
```json
{
    "code": 0,
    "message": "",
    "data": [
        {
            "server_id": "comet-1",
            "region": "sh",
            "zone": "sh001",
            "env": "dev",
            "addr": "192.168.1.30:3109",
            "weight": 10,
            "offline": false,
            "addrs": [
                "47.89.10.97"
            ],
            "metadata": {
                "weight": "10",
                "offline": "false",
                "addrs": "47.89.10.97"
            }
        }
    ]
}
```
