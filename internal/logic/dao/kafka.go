package dao

import (
	"context"
	"strconv"

	pb "github.com/dej4vu/goim/api/logic"
	log "github.com/golang/glog"
	kafka "github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

// PushMsg push a message to databus.
func (d *Dao) PushMsg(c context.Context, op int32, server string, keys []string, msg []byte) (err error) {
	pushMsg := &pb.PushMsg{
		Type:      pb.PushMsg_PUSH,
		Operation: op,
		Server:    server,
		Keys:      keys,
		Msg:       msg,
	}
	b, err := proto.Marshal(pushMsg)
	if err != nil {
		return
	}
	msgKey := ""
	if len(keys) > 0 {
		msgKey = keys[0]
	}
	m := kafka.Message{
		Key:   []byte(msgKey),
		Value: b,
	}
	if err = d.kafkaPub.WriteMessages(c, m); err != nil {
		log.Errorf("PushMsg.send(push pushMsg:%v) error(%v)", pushMsg, err)
	}
	return
}

// KickMsg publishes a force-disconnect command for the given keys on a comet server.
func (d *Dao) KickMsg(c context.Context, op int32, server string, keys []string, msg []byte, reason string) (err error) {
	pushMsg := &pb.PushMsg{
		Type:      pb.PushMsg_KICK,
		Operation: op,
		Server:    server,
		Keys:      keys,
		Msg:       msg,
		Reason:    reason,
	}
	b, err := proto.Marshal(pushMsg)
	if err != nil {
		return
	}
	msgKey := server
	if len(keys) > 0 {
		msgKey = keys[0]
	}
	m := kafka.Message{
		Key:   []byte(msgKey),
		Value: b,
	}
	if err = d.kafkaPub.WriteMessages(c, m); err != nil {
		log.Errorf("KickMsg.send(kick pushMsg:%v) error(%v)", pushMsg, err)
	}
	return
}

// BroadcastRoomMsg push a message to databus.
func (d *Dao) BroadcastRoomMsg(c context.Context, op int32, room string, msg []byte) (err error) {
	pushMsg := &pb.PushMsg{
		Type:      pb.PushMsg_ROOM,
		Operation: op,
		Room:      room,
		Msg:       msg,
	}
	b, err := proto.Marshal(pushMsg)
	if err != nil {
		return
	}
	m := kafka.Message{
		Key:   []byte(room),
		Value: b,
	}
	if err = d.kafkaPub.WriteMessages(c, m); err != nil {
		log.Errorf("PushMsg.send(broadcast_room pushMsg:%v) error(%v)", pushMsg, err)
	}
	return
}

// BroadcastMsg push a message to databus.
func (d *Dao) BroadcastMsg(c context.Context, op, speed int32, msg []byte) (err error) {
	pushMsg := &pb.PushMsg{
		Type:      pb.PushMsg_BROADCAST,
		Operation: op,
		Speed:     speed,
		Msg:       msg,
	}
	b, err := proto.Marshal(pushMsg)
	if err != nil {
		return
	}
	m := kafka.Message{
		Key:   []byte(strconv.FormatInt(int64(op), 10)),
		Value: b,
	}
	if err = d.kafkaPub.WriteMessages(c, m); err != nil {
		log.Errorf("PushMsg.send(broadcast pushMsg:%v) error(%v)", pushMsg, err)
	}
	return
}
