package comet

import (
	"context"
	"testing"
	"time"

	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/comet/conf"
	"github.com/dej4vu/goim/internal/comet/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestCometConfig(disableChangeRoom bool) *conf.Config {
	c := conf.Default()
	c.Env.Host = "comet-test-1"
	c.Bucket.Size = 4
	c.Bucket.RoutineAmount = 2
	c.Protocol.DisableChangeRoom = disableChangeRoom
	return c
}

func TestOperateDisableChangeRoom(t *testing.T) {
	srv := NewServerWithClient(newTestCometConfig(true), nil, nil, nil, false)
	defer srv.Close()

	ch := NewChannel(5, 5)
	ch.Key = "k1"
	ch.Mid = 100
	b := srv.Bucket(ch.Key)
	require.NoError(t, b.Put("live://1", ch))

	p := &protocol.Proto{
		Op:   protocol.OpChangeRoom,
		Body: []byte("live://2"),
	}
	err := srv.Operate(context.Background(), p, ch, b)
	assert.ErrorIs(t, err, errors.ErrOperation)
	assert.Equal(t, "live://1", ch.RoomID)
}

func TestChannelKickIdempotentAndNonBlockingWhenSignalFull(t *testing.T) {
	ch := NewChannel(2, 2)
	require.NoError(t, ch.Push(&protocol.Proto{Op: 100, Body: []byte("m1")}))
	require.NoError(t, ch.Push(&protocol.Proto{Op: 100, Body: []byte("m2")}))
	// Signal buffer is now full; Kick must never block.
	done := make(chan struct{})
	go func() {
		notice := &protocol.Proto{Ver: 1, Op: protocol.OpDisconnectReply, Body: []byte("banned")}
		ch.Kick(notice)
		ch.Close()
		ch.Signal()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Kick/Close/Signal blocked on full signal channel")
	}
	assert.Equal(t, protocol.ProtoFinish, ch.Ready())
	kp := ch.TakeKickProto()
	require.NotNil(t, kp)
	assert.Equal(t, []byte("banned"), kp.Body)
	assert.Nil(t, ch.TakeKickProto())
}

func TestBucketDelIdempotent(t *testing.T) {
	b := NewBucket(&conf.Bucket{Size: 1, Channel: 16, Room: 16, RoutineAmount: 1, RoutineSize: 16})
	ch1 := NewChannel(4, 4)
	ch1.Key = "u1"
	ch1.IP = "127.0.0.1"
	ch2 := NewChannel(4, 4)
	ch2.Key = "u2"
	ch2.IP = "127.0.0.1"

	require.NoError(t, b.Put("live://room1", ch1))
	require.NoError(t, b.Put("live://room1", ch2))
	assert.Equal(t, int32(2), b.Room("live://room1").Online)

	// Double Del must be a safe no-op on the second call
	b.Del(ch1)
	b.Del(ch1)
	assert.Equal(t, 1, b.ChannelCount())
	assert.Equal(t, int32(1), b.Room("live://room1").Online)

	b.Del(ch2)
	assert.Equal(t, 0, b.ChannelCount())
	assert.Nil(t, b.Room("live://room1"))
}

func TestBucketPutSameKeySameRoomReconnect(t *testing.T) {
	b := NewBucket(&conf.Bucket{Size: 1, Channel: 16, Room: 16, RoutineAmount: 1, RoutineSize: 16})
	ch1 := NewChannel(4, 4)
	ch1.Key = "same-key"
	ch1.IP = "127.0.0.1"
	require.NoError(t, b.Put("live://solo-room", ch1))
	assert.Equal(t, int32(1), b.Room("live://solo-room").Online)

	// Reconnecting sole member with the same key into the same room must not hit ErrRoomDroped
	ch2 := NewChannel(4, 4)
	ch2.Key = "same-key"
	ch2.IP = "127.0.0.1"
	require.NoError(t, b.Put("live://solo-room", ch2))
	assert.Equal(t, 1, b.ChannelCount())
	require.NotNil(t, b.Room("live://solo-room"))
	assert.Equal(t, int32(1), b.Room("live://solo-room").Online)
	assert.Equal(t, ch2, b.Channel("same-key"))
	assert.Equal(t, protocol.ProtoFinish, ch1.Ready())

	// Old channel's deferred Del must not evict the new channel
	b.Del(ch1)
	assert.Equal(t, ch2, b.Channel("same-key"))
	assert.Equal(t, int32(1), b.Room("live://solo-room").Online)
}
