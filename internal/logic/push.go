package logic

import (
	"context"

	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/logic/model"

	log "github.com/golang/glog"
)

// PushKeys push a message by keys.
func (l *Logic) PushKeys(c context.Context, op int32, keys []string, msg []byte) (err error) {
	servers, err := l.dao.ServersByKeys(c, keys)
	if err != nil {
		return
	}
	pushKeys := make(map[string][]string)
	for i, key := range keys {
		server := servers[i]
		if server != "" && key != "" {
			pushKeys[server] = append(pushKeys[server], key)
		}
	}
	for server := range pushKeys {
		if err = l.dao.PushMsg(c, op, server, pushKeys[server], msg); err != nil {
			return
		}
	}
	return
}

// PushMids push a message by mid.
func (l *Logic) PushMids(c context.Context, op int32, mids []int64, msg []byte) (err error) {
	keyServers, _, err := l.dao.KeysByMids(c, mids)
	if err != nil {
		return
	}
	keys := make(map[string][]string)
	for key, server := range keyServers {
		if key == "" || server == "" {
			log.Warningf("push key:%s server:%s is empty", key, server)
			continue
		}
		keys[server] = append(keys[server], key)
	}
	for server, keys := range keys {
		if err = l.dao.PushMsg(c, op, server, keys, msg); err != nil {
			return
		}
	}
	return
}

// PushRoom push a message by room.
func (l *Logic) PushRoom(c context.Context, op int32, typ, room string, msg []byte) (err error) {
	return l.dao.BroadcastRoomMsg(c, op, model.EncodeRoomKey(typ, room), msg)
}

// PushAll push a message to all.
func (l *Logic) PushAll(c context.Context, op, speed int32, msg []byte) (err error) {
	return l.dao.BroadcastMsg(c, op, speed, msg)
}

// KickKeys forcefully disconnects the given connection keys and clears their routing mappings.
func (l *Logic) KickKeys(c context.Context, keys []string, reason string, op int32, msg []byte) (err error) {
	if len(keys) == 0 {
		return nil
	}
	if op == 0 {
		op = protocol.OpDisconnectReply
	}
	servers, err := l.dao.ServersByKeys(c, keys)
	if err != nil {
		return
	}
	kickByServer := make(map[string][]string)
	for i, key := range keys {
		server := servers[i]
		if server != "" && key != "" {
			kickByServer[server] = append(kickByServer[server], key)
			_, _ = l.dao.DelRoomMapping(c, 0, key, server, "")
		}
	}
	for server, skeys := range kickByServer {
		if err = l.dao.KickMsg(c, op, server, skeys, msg, reason); err != nil {
			return
		}
	}
	return
}

// KickMids forcefully disconnects all active connections for the given mids and clears their routing & room audience entries.
// When roomID is non-empty (format "type://room"), only connections of those mids
// inside the given room are kicked; connections in other rooms stay untouched.
func (l *Logic) KickMids(c context.Context, mids []int64, reason string, op int32, msg []byte, roomID string) (err error) {
	if len(mids) == 0 {
		return nil
	}
	if op == 0 {
		op = protocol.OpDisconnectReply
	}
	midKeyServers, err := l.dao.KeysByMidsMap(c, mids)
	if err != nil {
		return
	}
	kickByServer := make(map[string][]string)
	for mid, ks := range midKeyServers {
		for key, server := range ks {
			if key == "" || server == "" {
				continue
			}
			if roomID != "" {
				// Room-scoped kick: only touch connections whose routing room matches.
				actual, rerr := l.dao.RoomByKey(c, key)
				if rerr != nil {
					log.Errorf("KickMids RoomByKey(%s) error(%v)", key, rerr)
					continue
				}
				if actual != roomID {
					continue
				}
			}
			kickByServer[server] = append(kickByServer[server], key)
			_, _ = l.dao.DelRoomMapping(c, mid, key, server, roomID)
		}
	}
	for server, skeys := range kickByServer {
		if err = l.dao.KickMsg(c, op, server, skeys, msg, reason); err != nil {
			return
		}
	}
	return
}
