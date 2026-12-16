package job

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync/atomic"
	"time"

	"github.com/dej4vu/goim/api/comet"
	"github.com/dej4vu/goim/internal/job/conf"
	"github.com/dej4vu/goim/internal/registry/etcd"

	log "github.com/golang/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

var (
	// grpc options
	grpcKeepAliveTime    = time.Duration(10) * time.Second
	grpcKeepAliveTimeout = time.Duration(3) * time.Second
	grpcBackoffMaxDelay  = time.Duration(3) * time.Second
	grpcMaxSendMsgSize   = 1 << 24
	grpcMaxCallMsgSize   = 1 << 24
)

const (
	// grpc options
	grpcInitialWindowSize     = 1 << 24
	grpcInitialConnWindowSize = 1 << 24
)

func newCometClient(addr string) (comet.CometClient, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient(addr,
		[]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithInitialWindowSize(grpcInitialWindowSize),
			grpc.WithInitialConnWindowSize(grpcInitialConnWindowSize),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(grpcMaxCallMsgSize)),
			grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(grpcMaxSendMsgSize)),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoff.Config{
					BaseDelay:  time.Second,
					Multiplier: 1.6,
					Jitter:     0.2,
					MaxDelay:   grpcBackoffMaxDelay,
				},
				MinConnectTimeout: time.Second,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                grpcKeepAliveTime,
				Timeout:             grpcKeepAliveTimeout,
				PermitWithoutStream: true,
			}),
		}...,
	)
	if err != nil {
		return nil, nil, err
	}
	return comet.NewCometClient(conn), conn, nil
}

// Comet is a comet.
type Comet struct {
	serverID      string
	addr          string
	client        comet.CometClient
	conn          *grpc.ClientConn
	pushChan      []chan *comet.PushMsgReq
	roomChan      []chan *comet.BroadcastRoomReq
	kickChan      []chan *comet.KickReq
	broadcastChan chan *comet.BroadcastReq
	pushChanNum   uint64
	kickChanNum   uint64
	routineSize   uint64

	ctx    context.Context
	cancel context.CancelFunc
}

// NewComet new a comet.
func NewComet(in *etcd.Instance, c *conf.Comet) (*Comet, error) {
	if in == nil || in.ServerID == "" || in.Addr == "" {
		return nil, fmt.Errorf("invalid comet instance: %+v", in)
	}
	cmt := &Comet{
		serverID:      in.ServerID,
		addr:          in.Addr,
		pushChan:      make([]chan *comet.PushMsgReq, c.RoutineSize),
		roomChan:      make([]chan *comet.BroadcastRoomReq, c.RoutineSize),
		kickChan:      make([]chan *comet.KickReq, c.RoutineSize),
		broadcastChan: make(chan *comet.BroadcastReq, c.RoutineSize),
		routineSize:   uint64(c.RoutineSize),
	}
	var err error
	if cmt.client, cmt.conn, err = newCometClient(in.Addr); err != nil {
		return nil, err
	}
	cmt.ctx, cmt.cancel = context.WithCancel(context.Background())

	for i := 0; i < c.RoutineSize; i++ {
		cmt.pushChan[i] = make(chan *comet.PushMsgReq, c.RoutineChan)
		cmt.roomChan[i] = make(chan *comet.BroadcastRoomReq, c.RoutineChan)
		cmt.kickChan[i] = make(chan *comet.KickReq, c.RoutineChan)
		go cmt.process(cmt.pushChan[i], cmt.roomChan[i], cmt.kickChan[i], cmt.broadcastChan)
	}
	return cmt, nil
}

// Push push a user message.
func (c *Comet) Push(arg *comet.PushMsgReq) (err error) {
	idx := atomic.AddUint64(&c.pushChanNum, 1) % c.routineSize
	select {
	case c.pushChan[idx] <- arg:
	default:
		return ErrCometFull
	}
	return
}

// BroadcastRoom broadcast a room message.
func (c *Comet) BroadcastRoom(arg *comet.BroadcastRoomReq) (err error) {
	// Route by room ID so all messages of one room share a single ordered worker.
	h := fnv.New32a()
	_, _ = h.Write([]byte(arg.RoomID))
	idx := uint64(h.Sum32()) % c.routineSize
	select {
	case c.roomChan[idx] <- arg:
	default:
		return ErrCometFull
	}
	return
}

// Broadcast broadcast a message.
func (c *Comet) Broadcast(arg *comet.BroadcastReq) (err error) {
	select {
	case c.broadcastChan <- arg:
	default:
		return ErrCometFull
	}
	return
}

// Kick force disconnects specified keys on this comet.
func (c *Comet) Kick(arg *comet.KickReq) (err error) {
	idx := atomic.AddUint64(&c.kickChanNum, 1) % c.routineSize
	select {
	case c.kickChan[idx] <- arg:
	default:
		return ErrCometFull
	}
	return
}

const cometRPCTimeout = 5 * time.Second

func (c *Comet) process(pushChan chan *comet.PushMsgReq, roomChan chan *comet.BroadcastRoomReq, kickChan chan *comet.KickReq, broadcastChan chan *comet.BroadcastReq) {
	for {
		select {
		case broadcastArg := <-broadcastChan:
			ctx, cancel := context.WithTimeout(c.ctx, cometRPCTimeout)
			_, err := c.client.Broadcast(ctx, &comet.BroadcastReq{
				Proto:   broadcastArg.Proto,
				ProtoOp: broadcastArg.ProtoOp,
				Speed:   broadcastArg.Speed,
			})
			cancel()
			if err != nil {
				log.Errorf("c.client.Broadcast(%s, reply) serverId:%s error(%v)", broadcastArg, c.serverID, err)
			}
		case roomArg := <-roomChan:
			ctx, cancel := context.WithTimeout(c.ctx, cometRPCTimeout)
			_, err := c.client.BroadcastRoom(ctx, &comet.BroadcastRoomReq{
				RoomID: roomArg.RoomID,
				Proto:  roomArg.Proto,
			})
			cancel()
			if err != nil {
				log.Errorf("c.client.BroadcastRoom(%s, reply) serverId:%s error(%v)", roomArg, c.serverID, err)
			}
		case pushArg := <-pushChan:
			ctx, cancel := context.WithTimeout(c.ctx, cometRPCTimeout)
			_, err := c.client.PushMsg(ctx, &comet.PushMsgReq{
				Keys:    pushArg.Keys,
				Proto:   pushArg.Proto,
				ProtoOp: pushArg.ProtoOp,
			})
			cancel()
			if err != nil {
				log.Errorf("c.client.PushMsg(%s, reply) serverId:%s error(%v)", pushArg, c.serverID, err)
			}
		case kickArg := <-kickChan:
			ctx, cancel := context.WithTimeout(c.ctx, cometRPCTimeout)
			_, err := c.client.Kick(ctx, &comet.KickReq{
				Keys:   kickArg.Keys,
				Proto:  kickArg.Proto,
				Reason: kickArg.Reason,
			})
			cancel()
			if err != nil {
				log.Errorf("c.client.Kick(%v) serverId:%s error(%v)", kickArg, c.serverID, err)
			}
		case <-c.ctx.Done():
			return
		}
	}
}

// Close close the resources.
func (c *Comet) Close() (err error) {
	finish := make(chan struct{}, 1)
	stopPoll := make(chan struct{})
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			n := len(c.broadcastChan)
			for _, ch := range c.pushChan {
				n += len(ch)
			}
			for _, ch := range c.roomChan {
				n += len(ch)
			}
			for _, ch := range c.kickChan {
				n += len(ch)
			}
			if n == 0 {
				finish <- struct{}{}
				return
			}
			select {
			case <-stopPoll:
				return
			case <-ticker.C:
			}
		}
	}()
	select {
	case <-finish:
		log.Info("close comet finish")
	case <-time.After(5 * time.Second):
		err = fmt.Errorf("close comet(server:%s push:%d room:%d broadcast:%d) timeout", c.serverID, len(c.pushChan), len(c.roomChan), len(c.broadcastChan))
	}
	close(stopPoll)
	c.cancel()
	if c.conn != nil {
		_ = c.conn.Close()
	}
	return
}
