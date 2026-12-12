package grpc

import (
	"context"
	"testing"

	pb "github.com/dej4vu/goim/api/comet"
	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/comet"
	"github.com/dej4vu/goim/internal/comet/conf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCometGRPCKickDetachesRoomAndSignalsChannel(t *testing.T) {
	cfg := conf.Default()
	cfg.Env.Host = "comet-1"
	cfg.Bucket.Size = 4
	cfg.Bucket.RoutineAmount = 2
	cSrv := comet.NewServerWithClient(cfg, nil, nil, nil, false)
	defer cSrv.Close()

	ch := comet.NewChannel(5, 5)
	ch.Key = "user-key-99"
	ch.Mid = 99
	ch.IP = "127.0.0.1"
	b := cSrv.Bucket(ch.Key)
	require.NoError(t, b.Put("live://room-1", ch))

	rpcImpl := &server{srv: cSrv}
	reply, err := rpcImpl.Kick(context.Background(), &pb.KickReq{
		Keys:   []string{"user-key-99", "non-existent"},
		Reason: "banned_in_room",
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), reply.Kicked)
	assert.Nil(t, b.Channel(ch.Key))
	assert.Nil(t, b.Room("live://room-1"))
	assert.Equal(t, protocol.ProtoFinish, ch.Ready())
	kp := ch.TakeKickProto()
	require.NotNil(t, kp)
	assert.Equal(t, protocol.OpDisconnectReply, kp.Op)
	assert.Equal(t, []byte("banned_in_room"), kp.Body)
}
