package job

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	pb "github.com/dej4vu/goim/api/logic"
	"github.com/dej4vu/goim/internal/job/conf"
	"github.com/dej4vu/goim/internal/registry/etcd"
	log "github.com/golang/glog"
	kafka "github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

// Job is push job.
type Job struct {
	c        *conf.Config
	consumer *kafka.Reader
	etcdCli  *etcd.Client
	ownEtcd  bool

	ctx    context.Context
	cancel context.CancelFunc

	cometsMu     sync.RWMutex
	cometServers map[string]*Comet

	rooms      map[string]*Room
	roomsMutex sync.RWMutex
}

// New new a push job.
func New(c *conf.Config) *Job {
	etcdCli, err := etcd.NewClient(c.Etcd)
	if err != nil {
		panic(err)
	}
	return NewWithEtcd(c, etcdCli, true)
}

// NewWithEtcd creates a push job using an existing etcd client (may be nil in unit tests).
func NewWithEtcd(c *conf.Config, etcdCli *etcd.Client, ownEtcd bool) *Job {
	ctx, cancel := context.WithCancel(context.Background())
	j := &Job{
		c:            c,
		consumer:     newKafkaSub(c.Kafka),
		etcdCli:      etcdCli,
		ownEtcd:      ownEtcd,
		ctx:          ctx,
		cancel:       cancel,
		cometServers: make(map[string]*Comet),
		rooms:        make(map[string]*Room),
	}
	j.watchComet()
	return j
}

func newKafkaSub(c *conf.Kafka) *kafka.Reader {
	if c == nil || len(c.Brokers) == 0 {
		return nil
	}
	minBytes := c.MinBytes
	if minBytes <= 0 {
		minBytes = 1
	}
	maxBytes := c.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 10 << 20
	}
	maxWait := time.Duration(c.MaxWait)
	if maxWait <= 0 {
		// kafka-go uses MaxWait as both the broker max_wait and the connection
		// read deadline; a short value races the broker's empty-batch response
		// and causes idle i/o timeouts. Keep >= 1s (latency is bounded by
		// minBytes=1, not by MaxWait).
		maxWait = 2 * time.Second
	}
	commitInterval := time.Duration(c.CommitInterval)
	if commitInterval <= 0 {
		commitInterval = time.Second
	}
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:           c.Brokers,
		GroupID:           c.Group,
		Topic:             c.Topic,
		MinBytes:          minBytes,
		MaxBytes:          maxBytes,
		MaxWait:           maxWait,
		StartOffset:       kafka.LastOffset,
		SessionTimeout:    10 * time.Second,
		RebalanceTimeout:  10 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		CommitInterval:    commitInterval,
		ErrorLogger:       kafka.LoggerFunc(log.Errorf),
	})
}

// Close close resounces.
func (j *Job) Close() error {
	if j.cancel != nil {
		j.cancel()
	}
	var errs []error
	if j.consumer != nil {
		if err := j.consumer.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	j.cometsMu.Lock()
	comets := j.cometServers
	j.cometServers = make(map[string]*Comet)
	j.cometsMu.Unlock()
	for _, c := range comets {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if j.ownEtcd && j.etcdCli != nil {
		if err := j.etcdCli.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Consume messages, watch signals
func (j *Job) Consume() {
	if j.consumer == nil {
		return
	}
	for {
		msg, err := j.consumer.FetchMessage(j.ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) || j.ctx.Err() != nil {
				return
			}
			log.Errorf("consumer error(%v)", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		// process push message
		pushMsg := new(pb.PushMsg)
		if err := proto.Unmarshal(msg.Value, pushMsg); err != nil {
			log.Errorf("proto.Unmarshal(%v) error(%v)", msg, err)
			// advance past the poison message to avoid an endless redelivery loop
			j.commit(msg)
			continue
		}
		if err := j.push(context.Background(), pushMsg); err != nil {
			log.Errorf("j.push(%v) error(%v)", pushMsg, err)
		}
		// Commit only after the message has been handled: a crash during
		// processing redelivers the message instead of dropping it
		// (at-least-once, matching the upstream MarkOffset + auto-commit
		// semantics without its loss window on slow processing).
		j.commit(msg)
		log.Infof("consume: %s/%d/%d\t%s\t%+v", msg.Topic, msg.Partition, msg.Offset, string(msg.Key), pushMsg)
	}
}

// commit acknowledges the offset of a handled message. Commits are
// asynchronous (ReaderConfig.CommitInterval), so this only stages the offset.
func (j *Job) commit(msg kafka.Message) {
	if err := j.consumer.CommitMessages(j.ctx, msg); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, io.ErrClosedPipe) {
			return
		}
		log.Errorf("consumer commit error(%v)", err)
	}
}

func (j *Job) watchComet() {
	if j.etcdCli == nil {
		return
	}
	prefix := ""
	if j.c.Etcd != nil {
		prefix = j.c.Etcd.Prefix
	}
	target := etcd.ServiceTarget(prefix, j.c.Env.DeployEnv, j.c.Env.Zone, etcd.ServiceComet)
	watchCh, err := etcd.WatchInstances(j.ctx, j.etcdCli, target)
	if err != nil {
		log.Errorf("watchComet etcd.WatchInstances(%s) error(%v)", target, err)
		return
	}
	select {
	case ins, ok := <-watchCh:
		if !ok {
			log.Error("watchComet init channel closed")
			return
		}
		if err := j.newAddress(ins); err != nil {
			log.Errorf("watchComet init newAddress error(%v)", err)
		} else {
			log.Infof("watchComet init comets=%d", len(ins))
		}
	case <-time.After(5 * time.Second):
		log.Warning("watchComet init instances timeout, continuing asynchronously")
	}
	go func() {
		for {
			select {
			case <-j.ctx.Done():
				return
			case ins, ok := <-watchCh:
				if !ok {
					log.Info("watchComet exit")
					return
				}
				if err := j.newAddress(ins); err != nil {
					log.Errorf("watchComet newAddress error(%v)", err)
					continue
				}
				log.Infof("watchComet change comets=%d", len(ins))
			}
		}
	}()
}

func (j *Job) newAddress(ins []*etcd.Instance) error {
	j.cometsMu.RLock()
	prev := j.cometServers
	j.cometsMu.RUnlock()

	comets := map[string]*Comet{}
	for _, in := range ins {
		if in == nil || in.ServerID == "" {
			continue
		}
		if old, ok := prev[in.ServerID]; ok && old.addr == in.Addr {
			comets[in.ServerID] = old
			continue
		}
		c, err := NewComet(in, j.c.Comet)
		if err != nil {
			log.Errorf("watchComet NewComet(%+v) error(%v)", in, err)
			continue
		}
		comets[in.ServerID] = c
		log.Infof("watchComet AddComet grpc:%+v", in)
	}
	j.cometsMu.Lock()
	j.cometServers = comets
	j.cometsMu.Unlock()

	for key, old := range prev {
		if next, ok := comets[key]; !ok || next != old {
			_ = old.Close()
			log.Infof("watchComet DelComet:%s", key)
		}
	}
	return nil
}

func (j *Job) getComet(serverID string) (*Comet, int) {
	j.cometsMu.RLock()
	c := j.cometServers[serverID]
	n := len(j.cometServers)
	j.cometsMu.RUnlock()
	return c, n
}

func (j *Job) snapshotComets() map[string]*Comet {
	j.cometsMu.RLock()
	res := make(map[string]*Comet, len(j.cometServers))
	for k, v := range j.cometServers {
		res[k] = v
	}
	j.cometsMu.RUnlock()
	return res
}
