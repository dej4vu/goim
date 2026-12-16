package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/dej4vu/goim/internal/comet"
	"github.com/dej4vu/goim/internal/comet/conf"
	"github.com/dej4vu/goim/internal/comet/grpc"
	md "github.com/dej4vu/goim/internal/logic/model"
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
	runtime.GOMAXPROCS(runtime.NumCPU())
	log.Infof("goim-comet [version: %s env: %+v] start", ver, conf.Conf.Env)
	etcdCli, err := etcd.NewClient(conf.Conf.Etcd)
	if err != nil {
		panic(err)
	}
	defer etcdCli.Close()
	// new comet server
	srv := comet.NewServerWithEtcd(conf.Conf, etcdCli, false)
	if err := comet.InitWhitelist(conf.Conf.Whitelist); err != nil {
		panic(err)
	}
	if err := comet.InitTCP(srv, conf.Conf.TCP.Bind, runtime.NumCPU()); err != nil {
		panic(err)
	}
	if err := comet.InitWebsocket(srv, conf.Conf.Websocket.Bind, runtime.NumCPU()); err != nil {
		panic(err)
	}
	if conf.Conf.Websocket.TLSOpen {
		if err := comet.InitWebsocketWithTLS(srv, conf.Conf.Websocket.TLSBind, conf.Conf.Websocket.CertFile, conf.Conf.Websocket.PrivateFile, runtime.NumCPU()); err != nil {
			panic(err)
		}
	}
	// new grpc server
	rpcSrv := grpc.New(conf.Conf.RPCServer, srv)
	reg := register(etcdCli)
	// signal
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGHUP, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT)
	for {
		s := <-c
		log.Infof("goim-comet get a signal %s", s.String())
		switch s {
		case syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT:
			if reg != nil {
				deregCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				if err := reg.Close(deregCtx); err != nil {
					log.Errorf("etcd deregister comet error(%v)", err)
				}
				cancel()
			}
			rpcSrv.GracefulStop()
			srv.Shutdown(5 * time.Second)
			log.Infof("goim-comet [version: %s] exit", ver)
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
		Offline:  env.Offline,
		Addrs:    env.Addrs,
		Metadata: map[string]string{
			md.MetaWeight:  strconv.FormatInt(env.Weight, 10),
			md.MetaOffline: strconv.FormatBool(env.Offline),
			md.MetaAddrs:   strings.Join(env.Addrs, ","),
		},
	}
	target := etcd.ServiceTarget(conf.Conf.Etcd.Prefix, env.DeployEnv, env.Zone, etcd.ServiceComet)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reg, err := etcd.Register(ctx, etcdCli, target, ins, conf.Conf.Etcd.LeaseTTL)
	if err != nil {
		panic(err)
	}
	return reg
}
