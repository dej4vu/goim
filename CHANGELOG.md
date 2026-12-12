#### goim

##### Version 2.1.0
> 1.Replaced bilibili/discovery with etcd v3 registry (lease keepalive, graceful deregister, self-healing watch)  
> 2.Replaced sarama/sarama-cluster with segmentio/kafka-go  
> 3.Upgraded to Go 1.23 and modern gRPC/Protobuf toolchain (grpc.NewClient + round_robin)  
> 4.Added HS256 JWT WS Ticket authentication with optional Redis one-time `jti` anti-replay  
> 5.Disabled client-initiated room switching by default (`disableChangeRoom = true`)  
> 6.Added end-to-end force kick (`POST /goim/kick/{mids,keys}` -> Kafka -> Job -> Comet.Kick)  
> 7.Added internal HTTP auth middleware (`X-Goim-Token` / Bearer) and `/healthz` endpoint  
> 8.Added room online audience ZSet and `GET /goim/online/room/audiences` API  

##### Version 2.0.0
> 1.router has been changed to redis  
> 2.Support node with redis online heartbeat maintenance  
> 3.Support for gRPC and Discovery services  
> 4.Support node connection number and weight scheduling  
> 5.Support node scheduling by region  
> 6.Support instruction subscription  
> 7.Support the current connection room switch  
> 8.Support multiple room types ({type}://{room_id})  
> 9.Support sending messages by device_id  
> 10.Support for room message aggregation  
> 11.Supports IPv6  
