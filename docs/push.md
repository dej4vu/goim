## goim Logic HTTP API

### 鉴权说明
在 `logic.toml` 中配置 `[httpServer] authToken`（生产环境建议必配）后，所有 `/goim/*` 接口都会校验请求头：
- `X-Goim-Token: <token>`，或
- `Authorization: Bearer <token>`

校验失败将返回 HTTP `401 Unauthorized`：
```json
{
    "code": -401,
    "message": "unauthorized"
}
```
`GET /healthz` 探活接口不要求鉴权。

### 错误码
```
OK              = 0     // 成功
RequestErr      = -400  // 请求参数错误
UnauthorizedErr = -401  // 未授权（Token 缺失或不匹配）
ServerErr       = -500  // 服务端内部错误
```

### 健康检查
`[GET] /healthz`

response:
```json
{
    "code": 0,
    "message": "",
    "data": {
        "status": "ok"
    }
}
```

### 按连接 Key 推送
`[POST] /goim/push/keys`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] operation` | int32 | 否 | 下行消息操作码 |
| `[query] keys` | []string | 否 | 目标连接 Key 列表（重复传参，如 `keys=k1&keys=k2`） |
| `[body]` | []byte | 否 | 透传消息体 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 按用户 Mid 推送
`[POST] /goim/push/mids`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] operation` | int32 | 否 | 下行消息操作码 |
| `[query] mids` | []int64 | 否 | 目标用户 ID 列表（如 `mids=1001&mids=1002`） |
| `[body]` | []byte | 否 | 透传消息体 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 按房间推送
`[POST] /goim/push/room`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] operation` | int32 | 是 | 下行消息操作码 |
| `[query] type` | string | 是 | 房间类型（如 `live`） |
| `[query] room` | string | 是 | 房间 ID |
| `[body]` | []byte | 否 | 透传消息体 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 全站广播
`[POST] /goim/push/all`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] operation` | int32 | 是 | 下行消息操作码 |
| `[query] speed` | int32 | 否 | 推送限速 |
| `[body]` | []byte | 否 | 透传消息体 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 按连接 Key 强制踢下线
`[POST] /goim/kick/keys`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] keys` | []string | 是 | 目标连接 Key 列表 |
| `[query] reason` | string | 否 | 踢人原因（日志及默认通知文案） |
| `[query] operation` | int32 | 否 | 断连前通知操作码，默认 `6`（`OpDisconnectReply`） |
| `[body]` | []byte | 否 | 可选断连前下发给客户端的通知载荷 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 按用户 Mid 强制踢下线
`[POST] /goim/kick/mids`

踢出指定 `mid` 的活跃连接，立即清理 Redis 路由与房间观众集合，并经由 Kafka -> Job -> Comet 摘除房间订阅并关闭连接。未传房间参数时踢出该用户的全部连接（全端下线）；传入 `type` + `room` 时仅踢出该房间内的连接。

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `[query] mids` | []int64 | 是 | 目标用户 ID 列表 |
| `[query] reason` | string | 否 | 踢人原因（如 `banned`） |
| `[query] operation` | int32 | 否 | 断连前通知操作码，默认 `6`（`OpDisconnectReply`） |
| `[query] type` | string | 否 | 房间类型（如 `live`），与 `room` 搭配使用 |
| `[query] room` | string | 否 | 房间 ID；设置 `room` 时必须同时提供 `type` |
| `[body]` | []byte | 否 | 可选断连前下发给客户端的通知载荷 |

response:
```json
{
    "code": 0,
    "message": ""
}
```

### 热门房间在线数排行
`[GET] /goim/online/top`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `type` | string | 是 | 房间类型 |
| `limit` | int | 是 | 返回前 N 个房间 |

response:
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

### 批量查询房间在线数
`[GET] /goim/online/room`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `type` | string | 是 | 房间类型 |
| `rooms` | []string | 是 | 房间 ID 列表 |

response:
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

### 分页查询房间在线观众
`[GET] /goim/online/room/audiences`

查询 Redis ZSet `room_aud_{type}://{room}` 中的去重在线观众 `mid`（按最近活跃时间倒序）。

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `type` | string | 是 | 房间类型（如 `live`） |
| `room` | string | 是 | 房间 ID |
| `offset` | int | 否 | 偏移量，默认 `0` |
| `limit` | int | 否 | 每页数量，默认 `50`，最大 `500` |

response:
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

### 查询全站在线总数
`[GET] /goim/online/total`

response:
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

### 获取加权调度节点
`[GET] /goim/nodes/weighted`

| 参数 | 类型 | 必填 | 说明 |
|:-----|:----:|:----:|:-----|
| `platform` | string | 否 | 客户端平台：`web` / `android` / `ios` |

response:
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

### 获取已注册 Comet 实例列表
`[GET] /goim/nodes/instances`

返回当前从 etcd v3 发现的 `comet` 实例快照：

response:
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
