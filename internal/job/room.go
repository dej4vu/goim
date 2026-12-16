package job

import (
	"errors"
	"sync"
	"time"

	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/job/conf"
	"github.com/dej4vu/goim/pkg/bytes"
	log "github.com/golang/glog"
)

var (
	// ErrComet commet error.
	ErrComet = errors.New("comet rpc is not available")
	// ErrCometFull comet chan full.
	ErrCometFull = errors.New("comet proto chan full")
	// ErrRoomFull room chan full.
	ErrRoomFull = errors.New("room proto chan full")

	roomReadyProto = new(protocol.Proto)
)

// Room room.
type Room struct {
	c       *conf.Room
	job     *Job
	id      string
	proto   chan *protocol.Proto
	closing chan struct{}
	once    sync.Once
}

// NewRoom new a room struct, store channel room info.
func NewRoom(job *Job, id string, c *conf.Room) (r *Room) {
	r = &Room{
		c:       c,
		id:      id,
		job:     job,
		proto:   make(chan *protocol.Proto, c.Batch*2),
		closing: make(chan struct{}),
	}
	go r.pushproc(c.Batch, time.Duration(c.Signal))
	return
}

// Push push msg to the room, if chan full discard it.
func (r *Room) Push(op int32, msg []byte) (err error) {
	var p = &protocol.Proto{
		Ver:  1,
		Op:   op,
		Body: msg,
	}
	select {
	case <-r.closing:
		return ErrRoomFull
	default:
	}
	select {
	case r.proto <- p:
	case <-r.closing:
		err = ErrRoomFull
	default:
		err = ErrRoomFull
	}
	return
}

// close stops the room goroutine exactly once. New Push calls fail fast so a
// caller can retry against the replacement room created by getRoom.
func (r *Room) close() {
	r.once.Do(func() { close(r.closing) })
}

// pushproc merge proto and push msgs in batch.
func (r *Room) pushproc(batch int, sigTime time.Duration) {
	var (
		n    int
		last time.Time
		p    *protocol.Proto
		buf  = bytes.NewWriterSize(int(protocol.MaxBodySize))
	)
	log.Infof("start room:%s goroutine", r.id)
	td := time.AfterFunc(sigTime, func() {
		select {
		case r.proto <- roomReadyProto:
		default:
		}
	})
	defer td.Stop()
	for {
		select {
		case p = <-r.proto:
		case <-r.closing:
			// Drain any message already buffered before the room was closed.
			for {
				select {
				case p = <-r.proto:
					if p == roomReadyProto {
						continue
					}
					p.WriteTo(buf)
					n++
					continue
				default:
				}
				break
			}
			if n > 0 {
				_ = r.job.broadcastRoomRawBytes(r.id, buf.Buffer())
			}
			return
		}
		if p != roomReadyProto {
			// merge buffer ignore error, always nil
			p.WriteTo(buf)
			if n++; n == 1 {
				last = time.Now()
				td.Reset(sigTime)
				continue
			} else if n < batch {
				if sigTime > time.Since(last) {
					continue
				}
			}
		} else {
			if n == 0 {
				r.exit()
				return
			}
		}
		_ = r.job.broadcastRoomRawBytes(r.id, buf.Buffer())
		// TODO use reset buffer
		// after push to room channel, renew a buffer, let old buffer gc
		buf = bytes.NewWriterSize(buf.Size())
		n = 0
		if r.c.Idle != 0 {
			td.Reset(time.Duration(r.c.Idle))
		} else {
			td.Reset(time.Minute)
		}
	}
}

// exit atomically removes the room from the registry before stopping the
// goroutine, so any concurrent Push either lands on this room's buffer (and is
// flushed below) or observes the closed state and is retried on a new room.
func (r *Room) exit() {
	r.job.delRoom(r.id, r)
	r.close()
}

func (j *Job) delRoom(roomID string, room *Room) {
	j.roomsMutex.Lock()
	if cur, ok := j.rooms[roomID]; ok && cur == room {
		delete(j.rooms, roomID)
	}
	j.roomsMutex.Unlock()
}

func (j *Job) getRoom(roomID string) *Room {
	for {
		j.roomsMutex.RLock()
		room, ok := j.rooms[roomID]
		j.roomsMutex.RUnlock()
		if ok && !room.isClosed() {
			return room
		}
		j.roomsMutex.Lock()
		if room, ok = j.rooms[roomID]; !ok || room.isClosed() {
			room = NewRoom(j, roomID, j.c.Room)
			j.rooms[roomID] = room
			log.Infof("new a room:%s active:%d", roomID, len(j.rooms))
		}
		j.roomsMutex.Unlock()
		return room
	}
}

func (r *Room) isClosed() bool {
	select {
	case <-r.closing:
		return true
	default:
		return false
	}
}
