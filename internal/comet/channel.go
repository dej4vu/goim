package comet

import (
	"sync"
	"sync/atomic"

	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/comet/errors"
	"github.com/dej4vu/goim/pkg/bufio"
)

// Channel used by message pusher send msg to write goroutine.
type Channel struct {
	Room      *Room
	RoomID    string
	CliProto  Ring
	signal    chan *protocol.Proto
	done      chan struct{}
	closeOnce sync.Once
	kickProto atomic.Pointer[protocol.Proto]
	Writer    bufio.Writer
	Reader    bufio.Reader
	Next      *Channel
	Prev      *Channel

	Mid      int64
	Key      string
	IP       string
	watchOps map[int32]struct{}
	mutex    sync.RWMutex
}

// NewChannel new a channel.
func NewChannel(cli, svr int) *Channel {
	c := new(Channel)
	c.CliProto.Init(cli)
	c.signal = make(chan *protocol.Proto, svr)
	c.done = make(chan struct{})
	c.watchOps = make(map[int32]struct{})
	return c
}

// Watch watch a operation.
func (c *Channel) Watch(accepts ...int32) {
	c.mutex.Lock()
	for _, op := range accepts {
		c.watchOps[op] = struct{}{}
	}
	c.mutex.Unlock()
}

// UnWatch unwatch an operation
func (c *Channel) UnWatch(accepts ...int32) {
	c.mutex.Lock()
	for _, op := range accepts {
		delete(c.watchOps, op)
	}
	c.mutex.Unlock()
}

// NeedPush verify if in watch.
func (c *Channel) NeedPush(op int32) bool {
	c.mutex.RLock()
	if _, ok := c.watchOps[op]; ok {
		c.mutex.RUnlock()
		return true
	}
	c.mutex.RUnlock()
	return false
}

// Push server push message.
func (c *Channel) Push(p *protocol.Proto) (err error) {
	select {
	case <-c.done:
		return errors.ErrSignalFullMsgDropped
	default:
	}
	select {
	case c.signal <- p:
	case <-c.done:
		err = errors.ErrSignalFullMsgDropped
	default:
		err = errors.ErrSignalFullMsgDropped
	}
	return
}

// Ready check the channel ready or close?
func (c *Channel) Ready() *protocol.Proto {
	select {
	case <-c.done:
		return protocol.ProtoFinish
	default:
	}
	select {
	case <-c.done:
		return protocol.ProtoFinish
	case p := <-c.signal:
		return p
	}
}

// Signal send signal to the channel, protocol ready.
func (c *Channel) Signal() {
	select {
	case c.signal <- protocol.ProtoReady:
	case <-c.done:
	}
}

// Close closes the channel idempotently without blocking.
func (c *Channel) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
}

// Kick stores an optional final disconnect notice frame and closes the channel.
func (c *Channel) Kick(p *protocol.Proto) {
	if p != nil {
		c.kickProto.Store(p)
	}
	c.Close()
}

// TakeKickProto atomically retrieves and clears any pending kick notice frame.
func (c *Channel) TakeKickProto() *protocol.Proto {
	return c.kickProto.Swap(nil)
}
