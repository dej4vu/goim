package comet

import (
	"context"
	"math/rand"
	"time"

	"github.com/dej4vu/goim/api/logic"
	"github.com/dej4vu/goim/internal/comet/conf"
	"github.com/dej4vu/goim/internal/registry/etcd"
	log "github.com/golang/glog"
	"github.com/zhenjl/cityhash"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	minServerHeartbeat = time.Minute * 10
	maxServerHeartbeat = time.Minute * 30
	// grpc options
	grpcInitialWindowSize     = 1 << 24
	grpcInitialConnWindowSize = 1 << 24
	grpcMaxSendMsgSize        = 1 << 24
	grpcMaxCallMsgSize        = 1 << 24
	grpcKeepAliveTime         = time.Second * 10
	grpcKeepAliveTimeout      = time.Second * 3
	grpcBackoffMaxDelay       = time.Second * 3
)

func newLogicClient(c *conf.Config, etcdCli *etcd.Client) (logic.LogicClient, *grpc.ClientConn) {
	r, err := etcd.NewGRPCResolver(etcdCli)
	if err != nil {
		panic(err)
	}
	prefix := ""
	if c.Etcd != nil {
		prefix = c.Etcd.Prefix
	}
	target := etcd.GRPCDialTarget(prefix, c.Env.DeployEnv, c.Env.Zone, etcd.ServiceLogic)
	dialTimeout := time.Duration(c.RPCClient.Dial)
	if dialTimeout <= 0 {
		dialTimeout = time.Second
	}
	conn, err := grpc.NewClient(target,
		[]grpc.DialOption{
			grpc.WithResolvers(r),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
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
				MinConnectTimeout: dialTimeout,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                grpcKeepAliveTime,
				Timeout:             grpcKeepAliveTimeout,
				PermitWithoutStream: true,
			}),
		}...)
	if err != nil {
		panic(err)
	}
	return logic.NewLogicClient(conn), conn
}

// Server is comet server.
type Server struct {
	c         *conf.Config
	round     *Round    // accept round store
	buckets   []*Bucket // subkey bucket
	bucketIdx uint32

	serverID   string
	rpcClient  logic.LogicClient
	rpcConn    *grpc.ClientConn
	etcdCli    *etcd.Client
	ownEtcdCli bool
	ctx        context.Context
	cancel     context.CancelFunc
}

// NewServer returns a new Server.
func NewServer(c *conf.Config) *Server {
	etcdCli, err := etcd.NewClient(c.Etcd)
	if err != nil {
		panic(err)
	}
	return NewServerWithEtcd(c, etcdCli, true)
}

// NewServerWithEtcd returns a new Server using a shared etcd client.
func NewServerWithEtcd(c *conf.Config, etcdCli *etcd.Client, ownEtcdCli bool) *Server {
	client, conn := newLogicClient(c, etcdCli)
	return NewServerWithClient(c, client, conn, etcdCli, ownEtcdCli)
}

// NewServerWithClient returns a new Server with an injected LogicClient (useful for testing).
func NewServerWithClient(c *conf.Config, client logic.LogicClient, conn *grpc.ClientConn, etcdCli *etcd.Client, ownEtcdCli bool) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		c:          c,
		round:      NewRound(c),
		rpcClient:  client,
		rpcConn:    conn,
		etcdCli:    etcdCli,
		ownEtcdCli: ownEtcdCli,
		ctx:        ctx,
		cancel:     cancel,
	}
	// init bucket
	s.buckets = make([]*Bucket, c.Bucket.Size)
	s.bucketIdx = uint32(c.Bucket.Size)
	for i := 0; i < c.Bucket.Size; i++ {
		s.buckets[i] = NewBucket(c.Bucket)
	}
	s.serverID = c.Env.Host
	if client != nil {
		go s.onlineproc()
	}
	return s
}

// Buckets return all buckets.
func (s *Server) Buckets() []*Bucket {
	return s.buckets
}

// Bucket get the bucket by subkey.
func (s *Server) Bucket(subKey string) *Bucket {
	idx := cityhash.CityHash32([]byte(subKey), uint32(len(subKey))) % s.bucketIdx
	if s.c.Debug {
		log.Infof("%s hit channel bucket index: %d use cityhash", subKey, idx)
	}
	return s.buckets[idx]
}

// RandServerHearbeat rand server heartbeat.
func (s *Server) RandServerHearbeat() time.Duration {
	return (minServerHeartbeat + time.Duration(rand.Int63n(int64(maxServerHeartbeat-minServerHeartbeat))))
}

// Close close the server.
func (s *Server) Close() (err error) {
	if s.cancel != nil {
		s.cancel()
	}
	if s.rpcConn != nil {
		_ = s.rpcConn.Close()
	}
	if s.ownEtcdCli && s.etcdCli != nil {
		_ = s.etcdCli.Close()
	}
	return
}

func (s *Server) onlineproc() {
	ticker := time.NewTicker(time.Second * 10)
	defer ticker.Stop()
	for {
		var (
			allRoomsCount map[string]int32
			err           error
		)
		roomCount := make(map[string]int32)
		for _, bucket := range s.buckets {
			for roomID, count := range bucket.RoomsCount() {
				roomCount[roomID] += count
			}
		}
		if allRoomsCount, err = s.RenewOnline(s.ctx, s.serverID, roomCount); err != nil {
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		for _, bucket := range s.buckets {
			bucket.UpRoomsCount(allRoomsCount)
		}
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
