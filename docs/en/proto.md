# comet and clients protocols
comet supports two protocols to communicate with client: WebSocket, TCP

## websocket                                                                   
**Request URL**

ws://DOMAIN/sub

**Protocol**

WebSocket Binary Frame. Response is same as the request. Each frame payload is a 16-byte big-endian binary header followed by the body, identical to the TCP packet header:

```
| packLen (4B) | headerLen (2B) | ver (2B) | op (4B) | seq (4B) | body |
```

    "ver": 102,
    "op": 10,
    "seq": 10,
    "body": {"data": "xxx"}
`packLen` is the total packet length (header included) and `headerLen` is always `16`.

**Request and Response Parameters**

| parameter     | is required  | type | comment|
| :-----     | :---  | :--- | :---       |
| packLen    | true  | int32 bigendian | Total packet length (16-byte header included) |
| headerLen  | true  | int16 bigendian | Header length, always 16 |
| ver        | true  | int16 bigendian | Protocol version |
| op         | true  | int32 bigendian | Operation |
| seq        | true  | int32 bigendian | Sequence number (Server returned number maps to client sent) |
| body       | false | binary | Message body, length = packLen - 16 |

## tcp                                                                         
**Request URL**

tcp://DOMAIN

**Protocol**

Binary. Response is same as the request.

**Request and Response Parameters**

| parameter     | is required  | type | comment|
| :-----     | :---  | :--- | :---       |
| package length        | true  | int32 bigendian | package length |
| header Length         | true  | int16 bigendian    | header length |
| ver        | true  | int16 bigendian    | Protocol version |
| operation          | true | int32 bigendian | Operation |
| seq         | true | int32 bigendian | Sequence number |
| body         | false | binary | $(package lenth) - $(header length) |

## Operations
| operation     | comment | 
| :-----     | :---  |
| 2 | Client send heartbeat|
| 3 | Server reply heartbeat|
| 5 | Downstream message reply |
| 6 | Server kick / disconnect notice (`OpDisconnectReply`) |
| 7 | authentication request (HS256 JWT WS Ticket or `{"ticket":"..."}` when `[auth] mode = "ticket"`) |
| 8 | authentication response |
| 12 | Client room switch (disabled by default via `disableChangeRoom = true` in `comet.toml`) |
| 13 | Room switch reply |

