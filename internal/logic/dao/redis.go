package dao

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/dej4vu/goim/internal/logic/model"
	log "github.com/golang/glog"
	"github.com/gomodule/redigo/redis"

	"github.com/zhenjl/cityhash"
)

const (
	_prefixMidServer     = "mid_%d"        // mid -> key:server
	_prefixKeyServer     = "key_%s"        // key -> server
	_prefixKeyRoom       = "kroom_%s"      // key -> roomID
	_prefixRoomAudiences = "room_aud_%s"   // roomID -> ZSet(mid -> lastSeenUnix)
	_prefixTicketJTI     = "ticket_jti_%s" // jti -> 1 (one-time WS ticket guard)
	_prefixServerOnline  = "ol_%s"         // server -> online
)

func keyMidServer(mid int64) string {
	return fmt.Sprintf(_prefixMidServer, mid)
}

func keyKeyServer(key string) string {
	return fmt.Sprintf(_prefixKeyServer, key)
}

func keyServerOnline(key string) string {
	return fmt.Sprintf(_prefixServerOnline, key)
}

func keyKeyRoom(key string) string {
	return fmt.Sprintf(_prefixKeyRoom, key)
}

func keyRoomAudiences(roomID string) string {
	return fmt.Sprintf(_prefixRoomAudiences, roomID)
}

func keyTicketJTI(jti string) string {
	return fmt.Sprintf(_prefixTicketJTI, jti)
}

// pingRedis check redis connection.
func (d *Dao) pingRedis(c context.Context) (err error) {
	conn := d.redis.Get()
	_, err = conn.Do("SET", "PING", "PONG")
	conn.Close()
	return
}

// AddMapping add a mapping.
// Mapping:
//	mid -> key_server
//	key -> server
func (d *Dao) AddMapping(c context.Context, mid int64, key, server string) (err error) {
	return d.AddRoomMapping(c, mid, key, server, "")
}

// AddRoomMapping stores routing mappings and optionally syncs room online audience set.
func (d *Dao) AddRoomMapping(c context.Context, mid int64, key, server, roomID string) (err error) {
	conn := d.redis.Get()
	defer conn.Close()
	var n = 2
	if mid > 0 {
		if err = conn.Send("HSET", keyMidServer(mid), key, server); err != nil {
			log.Errorf("conn.Send(HSET %d,%s,%s) error(%v)", mid, server, key, err)
			return
		}
		if err = conn.Send("EXPIRE", keyMidServer(mid), d.redisExpire); err != nil {
			log.Errorf("conn.Send(EXPIRE %d,%s,%s) error(%v)", mid, key, server, err)
			return
		}
		n += 2
	}
	if err = conn.Send("SET", keyKeyServer(key), server); err != nil {
		log.Errorf("conn.Send(HSET %d,%s,%s) error(%v)", mid, server, key, err)
		return
	}
	if err = conn.Send("EXPIRE", keyKeyServer(key), d.redisExpire); err != nil {
		log.Errorf("conn.Send(EXPIRE %d,%s,%s) error(%v)", mid, key, server, err)
		return
	}
	if roomID != "" {
		if err = conn.Send("SET", keyKeyRoom(key), roomID); err != nil {
			log.Errorf("conn.Send(SET kroom %s,%s) error(%v)", key, roomID, err)
			return
		}
		if err = conn.Send("EXPIRE", keyKeyRoom(key), d.redisExpire); err != nil {
			log.Errorf("conn.Send(EXPIRE kroom %s) error(%v)", key, err)
			return
		}
		n += 2
		if mid > 0 {
			now := time.Now().Unix()
			if err = conn.Send("ZADD", keyRoomAudiences(roomID), now, mid); err != nil {
				log.Errorf("conn.Send(ZADD room_aud %s,%d) error(%v)", roomID, mid, err)
				return
			}
			if err = conn.Send("EXPIRE", keyRoomAudiences(roomID), d.redisExpire); err != nil {
				log.Errorf("conn.Send(EXPIRE room_aud %s) error(%v)", roomID, err)
				return
			}
			n += 2
		}
	}
	if err = conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return
	}
	for i := 0; i < n; i++ {
		if _, err = conn.Receive(); err != nil {
			log.Errorf("conn.Receive() error(%v)", err)
			return
		}
	}
	return
}

// ExpireMapping expire a mapping.
func (d *Dao) ExpireMapping(c context.Context, mid int64, key string) (has bool, err error) {
	return d.ExpireRoomMapping(c, mid, key, "")
}

// ExpireRoomMapping renews routing TTLs and refreshes the user's score in room online audiences.
func (d *Dao) ExpireRoomMapping(c context.Context, mid int64, key, roomID string) (has bool, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	var n = 1
	if mid > 0 {
		if err = conn.Send("EXPIRE", keyMidServer(mid), d.redisExpire); err != nil {
			log.Errorf("conn.Send(EXPIRE %d,%s) error(%v)", mid, key, err)
			return
		}
		n++
	}
	if err = conn.Send("EXPIRE", keyKeyServer(key), d.redisExpire); err != nil {
		log.Errorf("conn.Send(EXPIRE %d,%s) error(%v)", mid, key, err)
		return
	}
	keyIdx := n - 1
	if roomID != "" {
		if err = conn.Send("EXPIRE", keyKeyRoom(key), d.redisExpire); err != nil {
			log.Errorf("conn.Send(EXPIRE kroom %s) error(%v)", key, err)
			return
		}
		n++
		if mid > 0 {
			now := time.Now().Unix()
			if err = conn.Send("ZADD", keyRoomAudiences(roomID), now, mid); err != nil {
				log.Errorf("conn.Send(ZADD room_aud %s,%d) error(%v)", roomID, mid, err)
				return
			}
			if err = conn.Send("EXPIRE", keyRoomAudiences(roomID), d.redisExpire); err != nil {
				log.Errorf("conn.Send(EXPIRE room_aud %s) error(%v)", roomID, err)
				return
			}
			n += 2
		}
	}
	if err = conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return
	}
	for i := 0; i < n; i++ {
		reply, rerr := conn.Receive()
		if rerr != nil {
			err = rerr
			log.Errorf("conn.Receive() error(%v)", err)
			return
		}
		if i == keyIdx {
			has, err = redis.Bool(reply, nil)
			if err != nil {
				log.Errorf("redis.Bool() error(%v)", err)
				return
			}
		}
	}
	return
}

// DelMapping del a mapping.
func (d *Dao) DelMapping(c context.Context, mid int64, key, server string) (has bool, err error) {
	return d.DelRoomMapping(c, mid, key, server, "")
}

// DelRoomMapping deletes routing mappings and removes mid from room online audiences if no other connections remain.
func (d *Dao) DelRoomMapping(c context.Context, mid int64, key, server, roomID string) (has bool, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	if roomID == "" && mid > 0 {
		if r, rerr := redis.String(conn.Do("GET", keyKeyRoom(key))); rerr == nil {
			roomID = r
		}
	}
	n := 2
	keyDelIdx := 0
	if mid > 0 {
		if err = conn.Send("HDEL", keyMidServer(mid), key); err != nil {
			log.Errorf("conn.Send(HDEL %d,%s,%s) error(%v)", mid, key, server, err)
			return
		}
		keyDelIdx = 1
		n++
	}
	if err = conn.Send("DEL", keyKeyServer(key)); err != nil {
		log.Errorf("conn.Send(DEL %d,%s,%s) error(%v)", mid, key, server, err)
		return
	}
	if err = conn.Send("DEL", keyKeyRoom(key)); err != nil {
		log.Errorf("conn.Send(DEL kroom %s) error(%v)", key, err)
		return
	}
	if err = conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return
	}
	for i := 0; i < n; i++ {
		reply, rerr := conn.Receive()
		if rerr != nil {
			err = rerr
			log.Errorf("conn.Receive() error(%v)", err)
			return
		}
		if i == keyDelIdx {
			has, err = redis.Bool(reply, nil)
			if err != nil {
				log.Errorf("redis.Bool() error(%v)", err)
				return
			}
		}
	}
	if mid > 0 && roomID != "" {
		remKeys, rerr := redis.Strings(conn.Do("HKEYS", keyMidServer(mid)))
		if rerr == nil {
			stillInRoom := false
			if len(remKeys) > 0 {
				args := make([]interface{}, 0, len(remKeys))
				for _, rk := range remKeys {
					args = append(args, keyKeyRoom(rk))
				}
				if rooms, merr := redis.Strings(conn.Do("MGET", args...)); merr == nil {
					for _, r := range rooms {
						if r == roomID {
							stillInRoom = true
							break
						}
					}
				}
			}
			if !stillInRoom {
				if _, rerr = conn.Do("ZREM", keyRoomAudiences(roomID), mid); rerr != nil {
					log.Errorf("conn.Do(ZREM room_aud %s %d) error(%v)", roomID, mid, rerr)
				}
			}
		}
	}
	return
}

// ConsumeTicketJTI atomically marks a ticket JTI as used via SET NX EX.
// Returns true if this is the first use, false if the JTI was already consumed.
func (d *Dao) ConsumeTicketJTI(c context.Context, jti string, ttlSeconds int64) (bool, error) {
	if jti == "" {
		return true, nil
	}
	if ttlSeconds <= 0 {
		ttlSeconds = 60
	}
	conn := d.redis.Get()
	defer conn.Close()
	reply, err := conn.Do("SET", keyTicketJTI(jti), "1", "EX", ttlSeconds, "NX")
	if err != nil {
		return false, err
	}
	return reply != nil, nil
}

// RoomAudiences returns paginated active member IDs in a room and the total active audience count.
func (d *Dao) RoomAudiences(c context.Context, roomID string, offset, limit int) (mids []int64, total int64, err error) {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	conn := d.redis.Get()
	defer conn.Close()
	zkey := keyRoomAudiences(roomID)
	cutoff := time.Now().Unix() - int64(d.redisExpire)
	if cutoff < 0 {
		cutoff = 0
	}
	_, _ = conn.Do("ZREMRANGEBYSCORE", zkey, "-inf", cutoff)
	total, err = redis.Int64(conn.Do("ZCARD", zkey))
	if err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []int64{}, 0, nil
	}
	raw, err := redis.Strings(conn.Do("ZREVRANGE", zkey, offset, offset+limit-1))
	if err != nil {
		return nil, 0, err
	}
	mids = make([]int64, 0, len(raw))
	for _, s := range raw {
		if id, perr := strconv.ParseInt(s, 10, 64); perr == nil {
			mids = append(mids, id)
		}
	}
	return mids, total, nil
}

// KeysByMidsMap returns mid -> (key -> server) map so KickMids can clean up each mid's mappings accurately.
func (d *Dao) KeysByMidsMap(c context.Context, mids []int64) (map[int64]map[string]string, error) {
	conn := d.redis.Get()
	defer conn.Close()
	result := make(map[int64]map[string]string, len(mids))
	for _, mid := range mids {
		if err := conn.Send("HGETALL", keyMidServer(mid)); err != nil {
			log.Errorf("conn.Send(HGETALL %d) error(%v)", mid, err)
			return nil, err
		}
	}
	if err := conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return nil, err
	}
	for _, mid := range mids {
		res, err := redis.StringMap(conn.Receive())
		if err != nil {
			log.Errorf("conn.Receive() error(%v)", err)
			return nil, err
		}
		if len(res) > 0 {
			result[mid] = res
		}
	}
	return result, nil
}

// ServersByKeys get a server by key.
func (d *Dao) ServersByKeys(c context.Context, keys []string) (res []string, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	var args []interface{}
	for _, key := range keys {
		args = append(args, keyKeyServer(key))
	}
	if res, err = redis.Strings(conn.Do("MGET", args...)); err != nil {
		log.Errorf("conn.Do(MGET %v) error(%v)", args, err)
	}
	return
}

// KeysByMids get a key server by mid.
func (d *Dao) KeysByMids(c context.Context, mids []int64) (ress map[string]string, olMids []int64, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	ress = make(map[string]string)
	for _, mid := range mids {
		if err = conn.Send("HGETALL", keyMidServer(mid)); err != nil {
			log.Errorf("conn.Do(HGETALL %d) error(%v)", mid, err)
			return
		}
	}
	if err = conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return
	}
	for idx := 0; idx < len(mids); idx++ {
		var (
			res map[string]string
		)
		if res, err = redis.StringMap(conn.Receive()); err != nil {
			log.Errorf("conn.Receive() error(%v)", err)
			return
		}
		if len(res) > 0 {
			olMids = append(olMids, mids[idx])
		}
		for k, v := range res {
			ress[k] = v
		}
	}
	return
}

// AddServerOnline add a server online.
func (d *Dao) AddServerOnline(c context.Context, server string, online *model.Online) (err error) {
	roomsMap := map[uint32]map[string]int32{}
	for room, count := range online.RoomCount {
		rMap := roomsMap[cityhash.CityHash32([]byte(room), uint32(len(room)))%64]
		if rMap == nil {
			rMap = make(map[string]int32)
			roomsMap[cityhash.CityHash32([]byte(room), uint32(len(room)))%64] = rMap
		}
		rMap[room] = count
	}
	key := keyServerOnline(server)
	for hashKey, value := range roomsMap {
		err = d.addServerOnline(c, key, strconv.FormatInt(int64(hashKey), 10), &model.Online{RoomCount: value, Server: online.Server, Updated: online.Updated})
		if err != nil {
			return
		}
	}
	return
}

func (d *Dao) addServerOnline(c context.Context, key string, hashKey string, online *model.Online) (err error) {
	conn := d.redis.Get()
	defer conn.Close()
	b, _ := json.Marshal(online)
	if err = conn.Send("HSET", key, hashKey, b); err != nil {
		log.Errorf("conn.Send(SET %s,%s) error(%v)", key, hashKey, err)
		return
	}
	if err = conn.Send("EXPIRE", key, d.redisExpire); err != nil {
		log.Errorf("conn.Send(EXPIRE %s) error(%v)", key, err)
		return
	}
	if err = conn.Flush(); err != nil {
		log.Errorf("conn.Flush() error(%v)", err)
		return
	}
	for i := 0; i < 2; i++ {
		if _, err = conn.Receive(); err != nil {
			log.Errorf("conn.Receive() error(%v)", err)
			return
		}
	}
	return
}

// ServerOnline get a server online.
func (d *Dao) ServerOnline(c context.Context, server string) (online *model.Online, err error) {
	online = &model.Online{RoomCount: map[string]int32{}}
	key := keyServerOnline(server)
	for i := 0; i < 64; i++ {
		ol, err := d.serverOnline(c, key, strconv.FormatInt(int64(i), 10))
		if err == nil && ol != nil {
			online.Server = ol.Server
			if ol.Updated > online.Updated {
				online.Updated = ol.Updated
			}
			for room, count := range ol.RoomCount {
				online.RoomCount[room] = count
			}
		}
	}
	return
}

func (d *Dao) serverOnline(c context.Context, key string, hashKey string) (online *model.Online, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	b, err := redis.Bytes(conn.Do("HGET", key, hashKey))
	if err != nil {
		if err != redis.ErrNil {
			log.Errorf("conn.Do(HGET %s %s) error(%v)", key, hashKey, err)
		}
		return
	}
	online = new(model.Online)
	if err = json.Unmarshal(b, online); err != nil {
		log.Errorf("serverOnline json.Unmarshal(%s) error(%v)", b, err)
		return
	}
	return
}

// DelServerOnline del a server online.
func (d *Dao) DelServerOnline(c context.Context, server string) (err error) {
	conn := d.redis.Get()
	defer conn.Close()
	key := keyServerOnline(server)
	if _, err = conn.Do("DEL", key); err != nil {
		log.Errorf("conn.Do(DEL %s) error(%v)", key, err)
	}
	return
}
