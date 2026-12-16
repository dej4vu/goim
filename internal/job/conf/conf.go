package conf

import (
	"flag"
	"os"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/dej4vu/goim/internal/registry/etcd"
	xtime "github.com/dej4vu/goim/pkg/time"
)

var (
	confPath  string
	region    string
	zone      string
	deployEnv string
	host      string
	// Conf config
	Conf *Config
)

func init() {
	var (
		defHost, _ = os.Hostname()
	)
	flag.StringVar(&confPath, "conf", "job-example.toml", "default config path")
	flag.StringVar(&region, "region", os.Getenv("REGION"), "avaliable region. or use REGION env variable, value: sh etc.")
	flag.StringVar(&zone, "zone", os.Getenv("ZONE"), "avaliable zone. or use ZONE env variable, value: sh001/sh002 etc.")
	flag.StringVar(&deployEnv, "deploy.env", os.Getenv("DEPLOY_ENV"), "deploy env. or use DEPLOY_ENV env variable, value: dev/fat1/uat/pre/prod etc.")
	flag.StringVar(&host, "host", defHost, "machine hostname. or use default machine hostname.")
}

// Init init config.
func Init() (err error) {
	Conf = Default()
	_, err = toml.DecodeFile(confPath, &Conf)
	return
}

// Default new a config with specified defualt value.
func Default() *Config {
	return &Config{
		Env:   &Env{Region: region, Zone: zone, DeployEnv: deployEnv, Host: host},
		Etcd:  etcd.DefaultConfig(),
		Comet: &Comet{RoutineChan: 1024, RoutineSize: 32},
		Kafka: &Kafka{
			Topic:          "goim-push-topic",
			Group:          "goim-push-group-job",
			Brokers:        []string{"127.0.0.1:9092"},
			MinBytes:       1,
			MaxBytes:       10 << 20,
			MaxWait:        xtime.Duration(250 * time.Millisecond),
			CommitInterval: xtime.Duration(time.Second),
		},
		Room: &Room{
			Batch:  20,
			Signal: xtime.Duration(100 * time.Millisecond),
			Idle:   xtime.Duration(time.Minute * 15),
		},
	}
}

// Config is job config.
type Config struct {
	Env   *Env
	Kafka *Kafka
	Etcd  *etcd.Config
	Comet *Comet
	Room  *Room
}

// Room is room config.
type Room struct {
	Batch  int
	Signal xtime.Duration
	Idle   xtime.Duration
}

// Comet is comet config.
type Comet struct {
	RoutineChan int
	RoutineSize int
}

// Kafka is kafka config.
type Kafka struct {
	// CommitInterval is the period between asynchronous offset commits of the
	// consumer group. It mirrors the upstream sarama-cluster auto-commit
	// interval and trades a small duplicate window for throughput.
	CommitInterval xtime.Duration
	Topic          string
	Group          string
	Brokers        []string
	MinBytes       int
	MaxBytes       int
	MaxWait        xtime.Duration
}

// Env is env config.
type Env struct {
	Region    string
	Zone      string
	DeployEnv string
	Host      string
}
