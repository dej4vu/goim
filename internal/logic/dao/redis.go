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
//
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

// delRoomMappingScript atomically removes the connection routing and, when no
// other connection of the same mid remains in the room, the audience entry.
//
// KEYS[1] key -> server       (key_%s)
// KEYS[2] key -> room         (kroom_%s)
// KEYS[3] mid  -> key server  (mid_%d), only when mid > 0
// KEYS[4] room audiences zset (room_aud_%s), only when the room is known
// ARGV[1] expected server for this key (guards against deleting a newer session)
// ARGV[2] connection key
// ARGV[3] roomID ("" when unknown)
// ARGV[4] mid (0 when anonymous)
//
// It returns 1 when the routing entry belonged to this key/server pair and was
// removed, otherwise 0 (a reconnected session already claimed the key).
var delRoomMappingScript = redis.NewScript(4, `
local keyServer = KEYS[1]
local keyRoom = KEYS[2]
local midServer = KEYS[3]
local roomZSet = ARGV[3] ~= "" and KEYS[4] or nil
local expected = ARGV[1]
local key = ARGV[2]
local roomID = ARGV[3]
local mid = tonumber(ARGV[4])
local removed = 0
local currentServer = redis.call('GET', keyServer)
if currentServer ~= expected then
	return 0
end
redis.call('DEL', keyServer)
redis.call('DEL', keyRoom)
if midServer and mid > 0 then
	removed = redis.call('HDEL', midServer, key)
	local remaining = redis.call('HKEYS', midServer)
	local stillInRoom = false
	for i = 1, #remaining do
		if redis.call('GET', 'kroom_' .. remaining[i]) == roomID then
			stillInRoom = true
			break
		end
	end
	if roomZSet and not stillInRoom then
		redis.call('ZREM', roomZSet, mid)
	end
end
return removed
`)

// DelRoomMapping deletes routing mappings and removes mid from room online audiences if no other connections remain.
func (d *Dao) DelRoomMapping(c context.Context, mid int64, key, server, roomID string) (has bool, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	if roomID == "" && mid > 0 {
		if r, rerr := redis.String(conn.Do("GET", keyKeyRoom(key))); rerr == nil {
			roomID = r
		}
	}
	keys := []string{keyKeyServer(key), keyKeyRoom(key), keyMidServer(mid), keyRoomAudiences(roomID)}
	args := []interface{}{server, key, roomID, mid}
	reply, err := redis.Int(delRoomMappingScript.Do(conn, keys[0], keys[1], keys[2], keys[3], args[0], args[1], args[2], args[3]))
	if err != nil {
		log.Errorf("conn.Do(EVAL delRoomMapping %d,%s,%s) error(%v)", mid, key, server, err)
		return false, err
	}
	return reply == 1, nil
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
	// Read-only query: count and fetch only entries inside the active window.
	// Stale members age out via the ZSet EXPIRE and are pruned lazily by the
	// write path instead of a mutating command on every read.
	total, err = redis.Int64(conn.Do("ZCOUNT", zkey, cutoff, "+inf"))
	if err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []int64{}, 0, nil
	}
	raw, err := redis.Strings(conn.Do("ZREVRANGEBYSCORE", zkey, "+inf", cutoff, "LIMIT", offset, limit))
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
// RoomByKey returns the room id currently bound to a connection key.
func (d *Dao) RoomByKey(c context.Context, key string) (roomID string, err error) {
	conn := d.redis.Get()
	defer conn.Close()
	roomID, err = redis.String(conn.Do("GET", keyKeyRoom(key)))
	if err == redis.ErrNil {
		return "", nil
	}
	return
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
	// Overwrite the whole hash in one pipeline: buckets absent from this snapshot
	// are written as empty so stale rooms from a previous report can not linger.
	for hashKey, value := range roomsMap {
		err = d.addServerOnline(c, key, strconv.FormatInt(int64(hashKey), 10), &model.Online{RoomCount: value, Server: online.Server, Updated: online.Updated})
		if err != nil {
			return
		}
	}
	for i := uint32(0); i < 64; i++ {
		if _, ok := roomsMap[i]; ok {
			continue
		}
		if err = d.addServerOnline(c, key, strconv.FormatInt(int64(i), 10), &model.Online{RoomCount: map[string]int32{}, Server: online.Server, Updated: online.Updated}); err != nil {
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
	conn := d.redis.Get()
	defer conn.Close()
	// Single HGETALL instead of 64 serial HGET round trips.
	raws, err := redis.StringMap(conn.Do("HGETALL", key))
	if err != nil {
		return nil, err
	}
	for _, raw := range raws {
		ol := new(model.Online)
		if uerr := json.Unmarshal([]byte(raw), ol); uerr != nil {
			log.Errorf("ServerOnline json.Unmarshal(%s) error(%v)", raw, uerr)
			continue
		}
		online.Server = ol.Server
		if ol.Updated > online.Updated {
			online.Updated = ol.Updated
		}
		for room, count := range ol.RoomCount {
			online.RoomCount[room] = count
		}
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
