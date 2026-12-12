package logic

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dej4vu/goim/internal/logic/auth"
	"github.com/dej4vu/goim/internal/logic/conf"
	"github.com/dej4vu/goim/internal/logic/dao"
	"github.com/dej4vu/goim/internal/logic/model"
	"github.com/dej4vu/goim/internal/registry/etcd"
	log "github.com/golang/glog"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	_onlineTick     = time.Second * 10
	_onlineDeadline = time.Minute * 5
)

// Logic struct
type Logic struct {
	c            *conf.Config
	etcdCli      *clientv3.Client
	ownEtcdCli   bool
	dao          *dao.Dao
	authVerifier *auth.Verifier

	ctx    context.Context
	cancel context.CancelFunc

	// online
	mu         sync.RWMutex
	totalIPs   int64
	totalConns int64
	roomCount  map[string]int32
	// load balancer
	nodes        []*etcd.Instance
	loadBalancer *LoadBalancer
	regions      map[string]string // province -> region
}

// New init
func New(c *conf.Config) (l *Logic) {
	var cli *clientv3.Client
	var own bool
	if c.Etcd != nil && len(c.Etcd.Endpoints) > 0 {
		var err error
		cli, err = etcd.NewClient(c.Etcd)
		if err != nil {
			panic(err)
		}
		own = true
	}
	return NewWithEtcd(c, cli, own)
}

// NewWithEtcd initializes Logic using an existing etcd client (may be nil in unit tests).
func NewWithEtcd(c *conf.Config, etcdCli *clientv3.Client, ownEtcdCli bool) (l *Logic) {
	ctx, cancel := context.WithCancel(context.Background())
	l = &Logic{
		c:            c,
		etcdCli:      etcdCli,
		ownEtcdCli:   ownEtcdCli,
		dao:          dao.New(c),
		ctx:          ctx,
		cancel:       cancel,
		roomCount:    make(map[string]int32),
		loadBalancer: NewLoadBalancer(),
		regions:      make(map[string]string),
	}
	if c.Auth != nil {
		mode := strings.ToLower(strings.TrimSpace(c.Auth.Mode))
		switch mode {
		case "ticket":
			verifier, err := auth.NewVerifier(c.Auth.Secret, time.Duration(c.Auth.ClockSkew))
			if err != nil {
				panic(err)
			}
			l.authVerifier = verifier
		case "":
			if c.Auth.Secret != "" {
				verifier, err := auth.NewVerifier(c.Auth.Secret, time.Duration(c.Auth.ClockSkew))
				if err != nil {
					panic(err)
				}
				l.authVerifier = verifier
			}
		case "none":
		default:
			panic(fmt.Errorf("unknown auth mode: %q (expected \"ticket\" or \"none\")", c.Auth.Mode))
		}
	}
	l.initRegions()
	l.initNodes()
	_ = l.loadOnline()
	go l.onlineproc()
	return l
}

// Ping ping resources is ok.
func (l *Logic) Ping(c context.Context) (err error) {
	return l.dao.Ping(c)
}

// Close close resources.
func (l *Logic) Close() {
	if l.cancel != nil {
		l.cancel()
	}
	if l.dao != nil {
		_ = l.dao.Close()
	}
	if l.ownEtcdCli && l.etcdCli != nil {
		_ = l.etcdCli.Close()
	}
}

func (l *Logic) initRegions() {
	for region, ps := range l.c.Regions {
		for _, province := range ps {
			l.regions[province] = region
		}
	}
}

func (l *Logic) initNodes() {
	if l.etcdCli == nil {
		return
	}
	prefix := ""
	if l.c.Etcd != nil {
		prefix = l.c.Etcd.Prefix
	}
	target := etcd.ServiceTarget(prefix, l.c.Env.DeployEnv, l.c.Env.Zone, etcd.ServiceComet)
	watchCh, err := etcd.WatchInstances(l.ctx, l.etcdCli, target)
	if err != nil {
		log.Errorf("etcd watch comet(%s) error(%v)", target, err)
		return
	}
	select {
	case ins, ok := <-watchCh:
		if ok {
			l.updateNodes(ins)
		} else {
			log.Error("etcd watch comet channel closed on startup")
			return
		}
	case <-time.After(3 * time.Second):
		log.Warning("etcd watch comet initial sync timeout, continuing asynchronously")
	}
	go func() {
		for {
			select {
			case <-l.ctx.Done():
				return
			case ins, ok := <-watchCh:
				if !ok {
					return
				}
				l.updateNodes(ins)
			}
		}
	}()
}

func (l *Logic) updateNodes(ins []*etcd.Instance) {
	active := make([]*etcd.Instance, 0, len(ins))
	for _, node := range ins {
		if node == nil || node.Offline {
			continue
		}
		active = append(active, node)
	}
	l.mu.Lock()
	l.nodes = active
	l.mu.Unlock()
	l.loadBalancer.Update(active)
}

func (l *Logic) onlineproc() {
	ticker := time.NewTicker(_onlineTick)
	defer ticker.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-ticker.C:
			if err := l.loadOnline(); err != nil {
				log.Errorf("onlineproc error(%v)", err)
			}
		}
	}
}

func (l *Logic) loadOnline() (err error) {
	var (
		roomCount  = make(map[string]int32)
		totalConns int64
	)
	l.mu.RLock()
	nodes := make([]*etcd.Instance, len(l.nodes))
	copy(nodes, l.nodes)
	l.mu.RUnlock()
	for _, server := range nodes {
		var online *model.Online
		online, err = l.dao.ServerOnline(context.Background(), server.ServerID)
		if err != nil {
			return
		}
		if online.Updated > 0 && time.Since(time.Unix(online.Updated, 0)) > _onlineDeadline {
			_ = l.dao.DelServerOnline(context.Background(), server.ServerID)
			continue
		}
		for roomID, count := range online.RoomCount {
			roomCount[roomID] += count
			totalConns += int64(count)
		}
	}
	l.mu.Lock()
	l.roomCount = roomCount
	l.totalConns = totalConns
	l.mu.Unlock()
	return
}
