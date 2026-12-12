package job

import (
	"context"
	"net"
	"testing"
	"time"

	pbcomet "github.com/dej4vu/goim/api/comet"
	pb "github.com/dej4vu/goim/api/logic"
	"github.com/dej4vu/goim/api/protocol"
	jobconf "github.com/dej4vu/goim/internal/job/conf"
	"github.com/dej4vu/goim/internal/registry/etcd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type fakeCometServer struct {
	pbcomet.UnimplementedCometServer
	kickCh chan *pbcomet.KickReq
}

func (f *fakeCometServer) Kick(ctx context.Context, req *pbcomet.KickReq) (*pbcomet.KickReply, error) {
	f.kickCh <- req
	return &pbcomet.KickReply{Kicked: int32(len(req.Keys))}, nil
}

func TestJobBroadcastWithZeroCometsNoPanic(t *testing.T) {
	cfg := jobconf.Default()
	cfg.Kafka = nil
	j := NewWithEtcd(cfg, nil, false)
	defer j.Close()

	err := j.push(context.Background(), &pb.PushMsg{
		Type:      pb.PushMsg_BROADCAST,
		Operation: 1000,
		Speed:     10,
		Msg:       []byte("hello"),
	})
	assert.NoError(t, err)
}

func TestJobKickEndToEndOverGRPC(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()

	fake := &fakeCometServer{kickCh: make(chan *pbcomet.KickReq, 1)}
	rpcSrv := grpc.NewServer()
	pbcomet.RegisterCometServer(rpcSrv, fake)
	go func() { _ = rpcSrv.Serve(lis) }()
	defer rpcSrv.Stop()

	jCfg := jobconf.Default()
	jCfg.Kafka = nil
	jCfg.Comet.RoutineSize = 2
	j := NewWithEtcd(jCfg, nil, false)
	defer j.Close()

	require.NoError(t, j.newAddress([]*etcd.Instance{
		{ServerID: "comet-node-1", Addr: addr},
	}))

	require.NoError(t, j.push(context.Background(), &pb.PushMsg{
		Type:      pb.PushMsg_KICK,
		Operation: protocol.OpDisconnectReply,
		Server:    "comet-node-1",
		Keys:      []string{"conn-key-42"},
		Reason:    "kicked_by_host",
	}))

	select {
	case req := <-fake.kickCh:
		assert.Equal(t, []string{"conn-key-42"}, req.Keys)
		assert.Equal(t, "kicked_by_host", req.Reason)
		require.NotNil(t, req.Proto)
		assert.Equal(t, protocol.OpDisconnectReply, req.Proto.Op)
		assert.Equal(t, []byte("kicked_by_host"), req.Proto.Body)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Kick RPC from job")
	}
}

func TestCometPushAndKickAfterCloseDoNotBlock(t *testing.T) {
	c, err := NewComet(&etcd.Instance{ServerID: "c1", Addr: "127.0.0.1:1"}, &jobconf.Comet{
		RoutineChan: 1,
		RoutineSize: 1,
	})
	require.NoError(t, err)
	require.NoError(t, c.Close())

	done := make(chan struct{})
	go func() {
		for i := 0; i < 4; i++ {
			_ = c.Push(&pbcomet.PushMsgReq{Keys: []string{"k"}})
			_ = c.Kick(&pbcomet.KickReq{Keys: []string{"k"}})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Push/Kick blocked after Comet.Close")
	}
}
