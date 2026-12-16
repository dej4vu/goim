package dao

import (
	"context"
	"errors"
	"time"

	"github.com/dej4vu/goim/internal/logic/conf"
	"github.com/gomodule/redigo/redis"
	kafka "github.com/segmentio/kafka-go"
)

// Dao dao.
type Dao struct {
	c           *conf.Config
	kafkaPub    *kafka.Writer
	redis       *redis.Pool
	redisExpire int32
}

// New new a dao and return.
func New(c *conf.Config) *Dao {
	d := &Dao{
		c:           c,
		kafkaPub:    newKafkaPub(c.Kafka),
		redis:       newRedis(c.Redis),
		redisExpire: int32(time.Duration(c.Redis.Expire) / time.Second),
	}
	return d
}

func newKafkaPub(c *conf.Kafka) *kafka.Writer {
	batchTimeout := time.Duration(c.BatchTimeout)
	if batchTimeout <= 0 {
		batchTimeout = 10 * time.Millisecond
	}
	batchSize := c.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	requiredAcks := kafka.RequiredAcks(c.RequiredAcks)
	if c.RequiredAcks == 0 {
		// Match the upstream sarama producer default: wait for all in-sync
		// replicas so a leader failover right after the ack can not lose a
		// message that the caller already saw as successfully published.
		requiredAcks = kafka.RequireAll
	}
	return &kafka.Writer{
		Addr:         kafka.TCP(c.Brokers...),
		Topic:        c.Topic,
		Balancer:     &kafka.Hash{},
		BatchSize:    batchSize,
		BatchTimeout: batchTimeout,
		RequiredAcks: requiredAcks,
		MaxAttempts:  10,
	}
}

func newRedis(c *conf.Redis) *redis.Pool {
	return &redis.Pool{
		MaxIdle:     c.Idle,
		MaxActive:   c.Active,
		IdleTimeout: time.Duration(c.IdleTimeout),
		Dial: func() (redis.Conn, error) {
			conn, err := redis.Dial(c.Network, c.Addr,
				redis.DialConnectTimeout(time.Duration(c.DialTimeout)),
				redis.DialReadTimeout(time.Duration(c.ReadTimeout)),
				redis.DialWriteTimeout(time.Duration(c.WriteTimeout)),
				redis.DialPassword(c.Auth),
			)
			if err != nil {
				return nil, err
			}
			return conn, nil
		},
	}
}

// Close close the resource.
func (d *Dao) Close() error {
	var errs []error
	if d.kafkaPub != nil {
		if err := d.kafkaPub.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if d.redis != nil {
		if err := d.redis.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Ping dao ping.
func (d *Dao) Ping(c context.Context) error {
	return d.pingRedis(c)
}
