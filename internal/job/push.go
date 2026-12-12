package job

import (
	"context"
	"fmt"

	"github.com/dej4vu/goim/api/comet"
	pb "github.com/dej4vu/goim/api/logic"
	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/pkg/bytes"
	log "github.com/golang/glog"
)

func (j *Job) push(ctx context.Context, pushMsg *pb.PushMsg) (err error) {
	switch pushMsg.Type {
	case pb.PushMsg_PUSH:
		err = j.pushKeys(pushMsg.Operation, pushMsg.Server, pushMsg.Keys, pushMsg.Msg)
	case pb.PushMsg_ROOM:
		err = j.getRoom(pushMsg.Room).Push(pushMsg.Operation, pushMsg.Msg)
	case pb.PushMsg_BROADCAST:
		err = j.broadcast(pushMsg.Operation, pushMsg.Msg, pushMsg.Speed)
	case pb.PushMsg_KICK:
		err = j.kickKeys(pushMsg.Operation, pushMsg.Server, pushMsg.Keys, pushMsg.Msg, pushMsg.Reason)
	default:
		err = fmt.Errorf("no match push type: %s", pushMsg.Type)
	}
	return
}

// pushKeys push a message to a batch of subkeys.
func (j *Job) pushKeys(operation int32, serverID string, subKeys []string, body []byte) (err error) {
	buf := bytes.NewWriterSize(len(body) + 64)
	p := &protocol.Proto{
		Ver:  1,
		Op:   operation,
		Body: body,
	}
	p.WriteTo(buf)
	p.Body = buf.Buffer()
	p.Op = protocol.OpRaw
	var args = comet.PushMsgReq{
		Keys:    subKeys,
		ProtoOp: operation,
		Proto:   p,
	}
	if c, total := j.getComet(serverID); c != nil {
		if err = c.Push(&args); err != nil {
			log.Errorf("c.Push(%v) serverID:%s error(%v)", &args, serverID, err)
		}
		log.Infof("pushKey:%s comets:%d", serverID, total)
	}
	return
}

// kickKeys dispatches a force-disconnect request to the target comet server.
func (j *Job) kickKeys(operation int32, serverID string, subKeys []string, body []byte, reason string) (err error) {
	if len(subKeys) == 0 {
		return nil
	}
	var p *protocol.Proto
	if len(body) > 0 || reason != "" {
		op := operation
		if op == 0 {
			op = protocol.OpDisconnectReply
		}
		payload := body
		if len(payload) == 0 {
			payload = []byte(reason)
		}
		p = &protocol.Proto{
			Ver:  1,
			Op:   op,
			Body: payload,
		}
	}
	args := &comet.KickReq{
		Keys:   subKeys,
		Proto:  p,
		Reason: reason,
	}
	if c, total := j.getComet(serverID); c != nil {
		if err = c.Kick(args); err != nil {
			log.Errorf("c.Kick(%v) serverID:%s error(%v)", args, serverID, err)
		}
		log.Infof("kickKeys:%s keys:%d comets:%d", serverID, len(subKeys), total)
	}
	return
}

// broadcast broadcast a message to all.
func (j *Job) broadcast(operation int32, body []byte, speed int32) (err error) {
	buf := bytes.NewWriterSize(len(body) + 64)
	p := &protocol.Proto{
		Ver:  1,
		Op:   operation,
		Body: body,
	}
	p.WriteTo(buf)
	p.Body = buf.Buffer()
	p.Op = protocol.OpRaw
	comets := j.snapshotComets()
	if len(comets) == 0 {
		return nil
	}
	speed /= int32(len(comets))
	var args = comet.BroadcastReq{
		ProtoOp: operation,
		Proto:   p,
		Speed:   speed,
	}
	for serverID, c := range comets {
		if err = c.Broadcast(&args); err != nil {
			log.Errorf("c.Broadcast(%v) serverID:%s error(%v)", &args, serverID, err)
		}
	}
	log.Infof("broadcast comets:%d", len(comets))
	return
}

// broadcastRoomRawBytes broadcast aggregation messages to room.
func (j *Job) broadcastRoomRawBytes(roomID string, body []byte) (err error) {
	args := comet.BroadcastRoomReq{
		RoomID: roomID,
		Proto: &protocol.Proto{
			Ver:  1,
			Op:   protocol.OpRaw,
			Body: body,
		},
	}
	comets := j.snapshotComets()
	for serverID, c := range comets {
		if err = c.BroadcastRoom(&args); err != nil {
			log.Errorf("c.BroadcastRoom(%v) roomID:%s serverID:%s error(%v)", &args, roomID, serverID, err)
		}
	}
	log.Infof("broadcastRoom comets:%d", len(comets))
	return
}
