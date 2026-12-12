package logic

import (
	"context"
	"sort"
	"strings"

	"github.com/dej4vu/goim/internal/logic/model"
)

var (
	_emptyTops = make([]*model.Top, 0)
)

// OnlineTop get the top online.
func (l *Logic) OnlineTop(c context.Context, typ string, n int) (tops []*model.Top, err error) {
	l.mu.RLock()
	for key, cnt := range l.roomCount {
		if strings.HasPrefix(key, typ) {
			_, roomID, err := model.DecodeRoomKey(key)
			if err != nil {
				continue
			}
			top := &model.Top{
				RoomID: roomID,
				Count:  cnt,
			}
			tops = append(tops, top)
		}
	}
	l.mu.RUnlock()
	sort.Slice(tops, func(i, j int) bool {
		return tops[i].Count > tops[j].Count
	})
	if len(tops) > n {
		tops = tops[:n]
	}
	if len(tops) == 0 {
		tops = _emptyTops
	}
	return
}

// OnlineRoom get rooms online.
func (l *Logic) OnlineRoom(c context.Context, typ string, rooms []string) (res map[string]int32, err error) {
	res = make(map[string]int32, len(rooms))
	l.mu.RLock()
	for _, room := range rooms {
		res[room] = l.roomCount[model.EncodeRoomKey(typ, room)]
	}
	l.mu.RUnlock()
	return
}

// OnlineRoomAudiences returns paginated online member IDs and total unique audience count for a room.
func (l *Logic) OnlineRoomAudiences(c context.Context, typ, room string, offset, limit int) ([]int64, int64, error) {
	return l.dao.RoomAudiences(c, model.EncodeRoomKey(typ, room), offset, limit)
}

// OnlineTotal get all online.
func (l *Logic) OnlineTotal(c context.Context) (int64, int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.totalIPs, l.totalConns
}
