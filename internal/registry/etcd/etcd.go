package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	xtime "github.com/dej4vu/goim/pkg/time"
	log "github.com/golang/glog"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/naming/endpoints"
	etcdresolver "go.etcd.io/etcd/client/v3/naming/resolver"
	"google.golang.org/grpc/resolver"
)

const (
	defaultPrefix      = "goim"
	defaultLeaseTTL    = int64(15)
	defaultDialTimeout = 5 * time.Second

	ServiceLogic = "logic"
	ServiceComet = "comet"
)

// Client aliases the etcd v3 client to avoid forcing callers to import clientv3 directly.
type Client = clientv3.Client

// Config defines etcd registry configuration.
type Config struct {
	Endpoints   []string       `toml:"endpoints"`
	DialTimeout xtime.Duration `toml:"dialTimeout"`
	Username    string         `toml:"username"`
	Password    string         `toml:"password"`
	Prefix      string         `toml:"prefix"`
	LeaseTTL    int64          `toml:"leaseTTL"`
}

// DefaultConfig returns a default etcd configuration.
func DefaultConfig() *Config {
	return &Config{
		Endpoints:   []string{"127.0.0.1:2379"},
		DialTimeout: xtime.Duration(defaultDialTimeout),
		Prefix:      defaultPrefix,
		LeaseTTL:    defaultLeaseTTL,
	}
}

// Instance represents a registered service node in etcd.
type Instance struct {
	ServerID string            `json:"server_id"`
	Region   string            `json:"region"`
	Zone     string            `json:"zone"`
	Env      string            `json:"env"`
	Addr     string            `json:"addr"`
	Weight   int64             `json:"weight"`
	Offline  bool              `json:"offline"`
	Addrs    []string          `json:"addrs,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ServiceTarget builds the etcd target key prefix: "{prefix}/{env}/{zone}/{service}".
func ServiceTarget(prefix, deployEnv, zone, service string) string {
	p := strings.Trim(prefix, "/")
	if p == "" {
		p = defaultPrefix
	}
	e := strings.Trim(deployEnv, "/")
	if e == "" {
		e = "dev"
	}
	z := strings.Trim(zone, "/")
	if z == "" {
		z = "default"
	}
	s := strings.Trim(service, "/")
	return fmt.Sprintf("%s/%s/%s/%s", p, e, z, s)
}

// GRPCDialTarget returns the gRPC dial target for etcd resolver.
func GRPCDialTarget(prefix, deployEnv, zone, service string) string {
	return "etcd:///" + ServiceTarget(prefix, deployEnv, zone, service)
}

// NewClient creates a new etcd v3 client.
func NewClient(cfg *Config) (*clientv3.Client, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	eps := cfg.Endpoints
	if len(eps) == 0 {
		eps = []string{"127.0.0.1:2379"}
	}
	dialTimeout := time.Duration(cfg.DialTimeout)
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	return clientv3.New(clientv3.Config{
		Endpoints:   eps,
		DialTimeout: dialTimeout,
		Username:    cfg.Username,
		Password:    cfg.Password,
	})
}

// NewGRPCResolver returns an etcd-backed gRPC resolver builder.
func NewGRPCResolver(client *clientv3.Client) (resolver.Builder, error) {
	return etcdresolver.NewBuilder(client)
}

// Registrar manages a service instance registration in etcd with automatic lease renewal and re-registration.
type Registrar struct {
	client  *clientv3.Client
	manager endpoints.Manager
	target  string
	key     string
	ins     *Instance
	ttl     int64

	mu      sync.Mutex
	leaseID clientv3.LeaseID
	closed  bool

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// Register registers an instance in etcd and maintains its lease in the background.
func Register(ctx context.Context, client *clientv3.Client, target string, ins *Instance, ttl int64) (*Registrar, error) {
	if client == nil {
		return nil, errors.New("etcd client is nil")
	}
	if ins == nil || ins.ServerID == "" || ins.Addr == "" {
		return nil, errors.New("invalid instance: serverID and addr are required")
	}
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	manager, err := endpoints.NewManager(client, target)
	if err != nil {
		return nil, err
	}
	rctx, cancel := context.WithCancel(context.Background())
	r := &Registrar{
		client:  client,
		manager: manager,
		target:  target,
		key:     target + "/" + ins.ServerID,
		ins:     ins,
		ttl:     ttl,
		ctx:     rctx,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	kaCh, err := r.registerOnce(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	go r.keepAliveLoop(kaCh)
	return r, nil
}

func (r *Registrar) registerOnce(ctx context.Context) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	leaseResp, err := r.client.Grant(ctx, r.ttl)
	if err != nil {
		return nil, fmt.Errorf("etcd grant lease: %w", err)
	}
	ep := endpoints.Endpoint{
		Addr:     r.ins.Addr,
		Metadata: r.ins,
	}
	if err := r.manager.AddEndpoint(ctx, r.key, ep, clientv3.WithLease(leaseResp.ID)); err != nil {
		_, _ = r.client.Revoke(context.Background(), leaseResp.ID)
		return nil, fmt.Errorf("etcd add endpoint %s: %w", r.key, err)
	}
	kaCh, err := r.client.KeepAlive(r.ctx, leaseResp.ID)
	if err != nil {
		_, _ = r.client.Revoke(context.Background(), leaseResp.ID)
		return nil, fmt.Errorf("etcd keepalive %s: %w", r.key, err)
	}
	r.mu.Lock()
	r.leaseID = leaseResp.ID
	r.mu.Unlock()
	log.Infof("etcd registered key=%s addr=%s lease=%x ttl=%ds", r.key, r.ins.Addr, leaseResp.ID, r.ttl)
	return kaCh, nil
}

func (r *Registrar) keepAliveLoop(kaCh <-chan *clientv3.LeaseKeepAliveResponse) {
	defer close(r.done)
	backoff := 500 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for {
		if kaCh != nil {
			for {
				select {
				case <-r.ctx.Done():
					return
				case _, ok := <-kaCh:
					if !ok {
						log.Warningf("etcd keepalive channel closed for key=%s, re-registering", r.key)
						kaCh = nil
					}
				}
				if kaCh == nil {
					break
				}
			}
		}

		select {
		case <-r.ctx.Done():
			return
		case <-time.After(backoff):
		}

		regCtx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		newCh, err := r.registerOnce(regCtx)
		cancel()
		if err != nil {
			log.Errorf("etcd re-register key=%s failed: %v", r.key, err)
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}
		backoff = 500 * time.Millisecond
		kaCh = newCh
	}
}

// Close gracefully removes the endpoint from etcd and revokes its lease.
func (r *Registrar) Close(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	r.cancel()
	<-r.done

	r.mu.Lock()
	leaseID := r.leaseID
	r.mu.Unlock()

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
	}
	var errs []error
	if err := r.manager.DeleteEndpoint(ctx, r.key); err != nil {
		errs = append(errs, err)
	}
	if leaseID != 0 {
		if _, err := r.client.Revoke(ctx, leaseID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// WatchInstances watches all endpoints under target and emits full sorted instance snapshots on changes.
func WatchInstances(ctx context.Context, client *clientv3.Client, target string) (<-chan []*Instance, error) {
	if client == nil {
		return nil, errors.New("etcd client is nil")
	}
	manager, err := endpoints.NewManager(client, target)
	if err != nil {
		return nil, err
	}
	watchCh, err := manager.NewWatchChannel(ctx)
	if err != nil {
		return nil, err
	}

	out := make(chan []*Instance, 8)
	go func() {
		defer close(out)
		current := make(map[string]*Instance)
		backoff := 500 * time.Millisecond
		const maxBackoff = 10 * time.Second
		for {
			if watchCh == nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				var werr error
				watchCh, werr = manager.NewWatchChannel(ctx)
				if werr != nil {
					log.Errorf("etcd rewatch target=%s failed: %v", target, werr)
					backoff *= 2
					if backoff > maxBackoff {
						backoff = maxBackoff
					}
					continue
				}
				current = make(map[string]*Instance)
				backoff = 500 * time.Millisecond
			}
			select {
			case <-ctx.Done():
				return
			case updates, ok := <-watchCh:
				if !ok {
					if ctx.Err() != nil {
						return
					}
					log.Warningf("etcd watch channel closed for target=%s, rebuilding watch", target)
					watchCh = nil
					continue
				}
				for _, up := range updates {
					switch up.Op {
					case endpoints.Add:
						ins := decodeInstance(up.Key, up.Endpoint)
						if ins != nil {
							current[up.Key] = ins
						}
					case endpoints.Delete:
						delete(current, up.Key)
					}
				}
				snap := snapshotInstances(current)
				select {
				case out <- snap:
				default:
					select {
					case <-out:
					default:
					}
					select {
					case out <- snap:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()
	return out, nil
}

func decodeInstance(key string, ep endpoints.Endpoint) *Instance {
	ins := &Instance{Addr: ep.Addr}
	if ep.Metadata != nil {
		if raw, err := json.Marshal(ep.Metadata); err == nil {
			_ = json.Unmarshal(raw, ins)
		}
	}
	if ins.Addr == "" {
		ins.Addr = ep.Addr
	}
	if ins.ServerID == "" {
		if idx := strings.LastIndex(key, "/"); idx >= 0 && idx+1 < len(key) {
			ins.ServerID = key[idx+1:]
		} else {
			ins.ServerID = key
		}
	}
	return ins
}

func snapshotInstances(m map[string]*Instance) []*Instance {
	res := make([]*Instance, 0, len(m))
	for _, ins := range m {
		cp := *ins
		if len(ins.Addrs) > 0 {
			cp.Addrs = append([]string(nil), ins.Addrs...)
		}
		if len(ins.Metadata) > 0 {
			cp.Metadata = make(map[string]string, len(ins.Metadata))
			for k, v := range ins.Metadata {
				cp.Metadata[k] = v
			}
		}
		res = append(res, &cp)
	}
	sort.Slice(res, func(i, j int) bool {
		return res[i].ServerID < res[j].ServerID
	})
	return res
}
