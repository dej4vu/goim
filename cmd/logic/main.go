package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dej4vu/goim/internal/logic"
	"github.com/dej4vu/goim/internal/logic/conf"
	"github.com/dej4vu/goim/internal/logic/grpc"
	"github.com/dej4vu/goim/internal/logic/http"
	"github.com/dej4vu/goim/internal/registry/etcd"
	"github.com/dej4vu/goim/pkg/ip"
	log "github.com/golang/glog"
)

const (
	ver = "2.1.0"
)

func main() {
	flag.Parse()
	log.MaxSize = 500 * 1024 * 1024
	if err := conf.Init(); err != nil {
		panic(err)
	}
	log.Infof("goim-logic [version: %s env: %+v] start", ver, conf.Conf.Env)
	etcdCli, err := etcd.NewClient(conf.Conf.Etcd)
	if err != nil {
		panic(err)
	}
	defer etcdCli.Close()
	srv := logic.NewWithEtcd(conf.Conf, etcdCli, false)
	httpSrv := http.New(conf.Conf.HTTPServer, srv)
	rpcSrv := grpc.New(conf.Conf.RPCServer, srv)
	reg := register(etcdCli)
	// signal
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGHUP, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT)
	for {
		s := <-c
		log.Infof("goim-logic get a signal %s", s.String())
		switch s {
		case syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT:
			if reg != nil {
				deregCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				if err := reg.Close(deregCtx); err != nil {
					log.Errorf("etcd deregister logic error(%v)", err)
				}
				cancel()
			}
			httpSrv.Close()
			rpcSrv.GracefulStop()
			srv.Close()
			log.Infof("goim-logic [version: %s] exit", ver)
			log.Flush()
			return
		case syscall.SIGHUP:
		default:
			return
		}
	}
}

func register(etcdCli *etcd.Client) *etcd.Registrar {
	env := conf.Conf.Env
	addr := ip.InternalIP()
	_, port, _ := net.SplitHostPort(conf.Conf.RPCServer.Addr)
	ins := &etcd.Instance{
		ServerID: env.Host,
		Region:   env.Region,
		Zone:     env.Zone,
		Env:      env.DeployEnv,
		Addr:     net.JoinHostPort(addr, port),
		Weight:   env.Weight,
	}
	target := etcd.ServiceTarget(conf.Conf.Etcd.Prefix, env.DeployEnv, env.Zone, etcd.ServiceLogic)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reg, err := etcd.Register(ctx, etcdCli, target, ins, conf.Conf.Etcd.LeaseTTL)
	if err != nil {
		panic(err)
	}
	return reg
}
