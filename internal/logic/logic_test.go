package logic

import (
	"context"
	"flag"
	"os"
	"testing"

	"github.com/dej4vu/goim/internal/logic/conf"
)

var (
	lg       *Logic
	hasInfra bool
)

func TestMain(m *testing.M) {
	if err := flag.Set("conf", "../../cmd/logic/logic-example.toml"); err != nil {
		panic(err)
	}
	flag.Parse()
	if err := conf.Init(); err != nil {
		panic(err)
	}
	lg = NewWithEtcd(conf.Conf, nil, false)
	if err := lg.Ping(context.TODO()); err == nil {
		hasInfra = true
	}
	os.Exit(m.Run())
}
