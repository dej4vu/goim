package logic

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/dej4vu/goim/api/protocol"
	"github.com/dej4vu/goim/internal/logic/auth"
	"github.com/dej4vu/goim/internal/logic/model"
	log "github.com/golang/glog"
	"github.com/google/uuid"
)

// Connect connected a conn.
func (l *Logic) Connect(c context.Context, server, cookie string, token []byte) (mid int64, key, roomID string, accepts []int32, hb int64, err error) {
	if l.authVerifier != nil {
		now := time.Now()
		claims, verr := l.authVerifier.VerifyTokenBody(token, now)
		if verr != nil {
			log.Errorf("authVerifier.VerifyTokenBody error(%v)", verr)
			return 0, "", "", nil, 0, verr
		}
		if l.c.Auth != nil && l.c.Auth.RequireRoom && claims.RoomID == "" {
			return 0, "", "", nil, 0, errors.New("ws ticket missing room_id")
		}
		if l.c.Auth != nil && l.c.Auth.OneTime {
			if claims.JTI == "" {
				return 0, "", "", nil, 0, errors.New("ws ticket missing jti")
			}
			ttl := claims.Expires - now.Unix() + int64(time.Duration(l.c.Auth.ClockSkew)/time.Second) + 5
			if ttl < 10 {
				ttl = 10
			}
			ok, cerr := l.dao.ConsumeTicketJTI(c, claims.JTI, ttl)
			if cerr != nil {
				log.Errorf("l.dao.ConsumeTicketJTI(%s) error(%v)", claims.JTI, cerr)
				return 0, "", "", nil, 0, cerr
			}
			if !ok {
				return 0, "", "", nil, 0, auth.ErrReplayedTicket
			}
		}
		mid = claims.Mid
		roomID = claims.RoomID
		accepts = claims.Accepts
		key = claims.Key
	} else {
		var params struct {
			Mid      int64   `json:"mid"`
			Key      string  `json:"key"`
			RoomID   string  `json:"room_id"`
			Platform string  `json:"platform"`
			Accepts  []int32 `json:"accepts"`
		}
		if err = json.Unmarshal(token, &params); err != nil {
			log.Errorf("json.Unmarshal(%s) error(%v)", token, err)
			return
		}
		mid = params.Mid
		roomID = params.RoomID
		accepts = params.Accepts
		key = params.Key
	}
	hb = int64(l.c.Node.Heartbeat) * int64(l.c.Node.HeartbeatMax)
	if key == "" {
		key = uuid.New().String()
	}
	if err = l.dao.AddRoomMapping(c, mid, key, server, roomID); err != nil {
		log.Errorf("l.dao.AddRoomMapping(%d,%s,%s,%s) error(%v)", mid, key, server, roomID, err)
		return
	}
	log.Infof("conn connected key:%s server:%s mid:%d room:%s", key, server, mid, roomID)
	return
}

// Disconnect disconnect a conn.
func (l *Logic) Disconnect(c context.Context, mid int64, key, server, roomID string) (has bool, err error) {
	if has, err = l.dao.DelRoomMapping(c, mid, key, server, roomID); err != nil {
		log.Errorf("l.dao.DelRoomMapping(%d,%s,%s) error(%v)", mid, key, server, err)
		return
	}
	log.Infof("conn disconnected key:%s server:%s mid:%d room:%s", key, server, mid, roomID)
	return
}

// Heartbeat heartbeat a conn.
func (l *Logic) Heartbeat(c context.Context, mid int64, key, server, roomID string) (err error) {
	has, err := l.dao.ExpireRoomMapping(c, mid, key, roomID)
	if err != nil {
		log.Errorf("l.dao.ExpireRoomMapping(%d,%s,%s) error(%v)", mid, key, server, err)
		return
	}
	if !has {
		if err = l.dao.AddRoomMapping(c, mid, key, server, roomID); err != nil {
			log.Errorf("l.dao.AddRoomMapping(%d,%s,%s,%s) error(%v)", mid, key, server, roomID, err)
			return
		}
	}
	log.Infof("conn heartbeat key:%s server:%s mid:%d room:%s", key, server, mid, roomID)
	return
}

// RenewOnline renew a server online.
func (l *Logic) RenewOnline(c context.Context, server string, roomCount map[string]int32) (map[string]int32, error) {
	online := &model.Online{
		Server:    server,
		RoomCount: roomCount,
		Updated:   time.Now().Unix(),
	}
	if err := l.dao.AddServerOnline(context.Background(), server, online); err != nil {
		return nil, err
	}
	l.mu.RLock()
	res := make(map[string]int32, len(l.roomCount))
	for k, v := range l.roomCount {
		res[k] = v
	}
	l.mu.RUnlock()
	return res, nil
}

// Receive receive a message.
func (l *Logic) Receive(c context.Context, mid int64, proto *protocol.Proto) (err error) {
	log.Infof("receive mid:%d message:%+v", mid, proto)
	return
}
