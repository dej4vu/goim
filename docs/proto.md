# comet 客户端通讯协议文档                                                     
comet支持两种协议和客户端通讯 websocket， tcp。

## websocket                                                                   
**请求URL**

ws://DOMAIN/sub

**协议格式**

WebSocket Binary Frame，请求和返回协议一致。每个 Frame 的 Payload 为「16 字节大端二进制头 + Body」，与 TCP 协议的包头格式完全相同：

```
| packLen (4B) | headerLen (2B) | ver (2B) | op (4B) | seq (4B) | body |
```

`packLen` 为整包长度（含包头），`headerLen` 固定为 `16`，`body` 为业务消息体。

**请求和返回参数说明**

| 参数名     | 必选  | 类型 | 说明       |
| :-----     | :---  | :--- | :---       |
| packLen    | true  | int32 bigendian | 整包长度（含 16 字节包头） |
| headerLen  | true  | int16 bigendian | 包头长度，固定为 16 |
| ver        | true  | int16 bigendian | 协议版本号 |
| op         | true  | int32 bigendian | 指令 |
| seq        | true  | int32 bigendian | 序列号（服务端返回和客户端发送一一对应） |
| body       | false | binary | 消息体，长度为 packLen - 16 |

## tcp                                                                         
**请求URL**

tcp://DOMAIN

**协议格式**

二进制，请求和返回协议一致

**请求&返回参数**

| 参数名     | 必选  | 类型 | 说明       |
| :-----     | :---  | :--- | :---       |
| package length        | true  | int32 bigendian | 包长度 |
| header Length         | true  | int16 bigendian    | 包头长度 |
| ver        | true  | int16 bigendian    | 协议版本 |
| operation          | true | int32 bigendian | 协议指令 |
| seq         | true | int32 bigendian | 序列号 |
| body         | false | binary | $(package lenth) - $(header length) |

## 指令
| 指令     | 说明  | 
| :-----     | :---  |
| 2 | 客户端请求心跳 |
| 3 | 服务端心跳答复 |
| 5 | 下行消息 |
| 6 | 服务端踢下线/断连通知（`OpDisconnectReply`） |
| 7 | auth认证（开启 `[auth] mode = "ticket"` 时传入 HS256 JWT Ticket 或 `{"ticket":"..."}`） |
| 8 | auth认证返回 |
| 12 | 客户端切换房间（默认在 `comet.toml` 中通过 `disableChangeRoom = true` 禁用） |
| 13 | 切换房间返回 |

