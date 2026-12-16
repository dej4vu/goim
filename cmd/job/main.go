package main

import (
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/dej4vu/goim/internal/job"
	"github.com/dej4vu/goim/internal/job/conf"
	log "github.com/golang/glog"
)

var (
	ver = "2.1.0"
)

func main() {
	flag.Parse()
	log.MaxSize = 500 * 1024 * 1024
	if err := conf.Init(); err != nil {
		panic(err)
	}
	log.Infof("goim-job [version: %s env: %+v] start", ver, conf.Conf.Env)
	// job
	j := job.New(conf.Conf)
	go j.Consume()
	// signal
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGHUP, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT)
	for {
		s := <-c
		log.Infof("goim-job get a signal %s", s.String())
		switch s {
		case syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGINT:
			j.Close()
			log.Infof("goim-job [version: %s] exit", ver)
			log.Flush()
			return
		case syscall.SIGHUP:
		default:
			return
		}
	}
}
