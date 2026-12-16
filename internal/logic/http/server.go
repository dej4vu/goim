package http

import (
	"context"
	nethttp "net/http"
	"time"

	"github.com/dej4vu/goim/internal/logic"
	"github.com/dej4vu/goim/internal/logic/conf"
	log "github.com/golang/glog"

	"github.com/gin-gonic/gin"
)

// Server is http server.
type Server struct {
	engine  *gin.Engine
	httpSrv *nethttp.Server
	logic   *logic.Logic
	c       *conf.HTTPServer
}

// New new a http server.
func New(c *conf.HTTPServer, l *logic.Logic) *Server {
	engine := gin.New()
	engine.Use(loggerHandler, recoverHandler)
	s := &Server{
		engine: engine,
		logic:  l,
		c:      c,
	}
	s.initRouter()
	s.httpSrv = &nethttp.Server{
		Addr:         c.Addr,
		Handler:      engine,
		ReadTimeout:  time.Duration(c.ReadTimeout),
		WriteTimeout: time.Duration(c.WriteTimeout),
	}
	go func() {
		if err := s.httpSrv.ListenAndServe(); err != nil && err != nethttp.ErrServerClosed {
			panic(err)
		}
	}()
	return s
}

// Handler returns the underlying HTTP handler (useful for testing).
func (s *Server) Handler() nethttp.Handler {
	return s.engine
}

func (s *Server) initRouter() {
	s.engine.GET("/healthz", func(c *gin.Context) {
		if s.logic != nil {
			ctx, cancel := context.WithTimeout(c.Request.Context(), time.Second)
			defer cancel()
			if err := s.logic.Ping(ctx); err != nil {
				c.Set(contextErrCode, ServerErr)
				c.JSON(nethttp.StatusServiceUnavailable, resp{
					Code:    ServerErr,
					Message: "dependency check failed: " + err.Error(),
				})
			}
			return
		}
		result(c, map[string]string{"status": "ok"}, OK)
	})
	group := s.engine.Group("/goim", authHandler(s.c.AuthToken))
	group.POST("/push/keys", s.pushKeys)
	group.POST("/push/mids", s.pushMids)
	group.POST("/push/room", s.pushRoom)
	group.POST("/push/all", s.pushAll)
	group.POST("/kick/keys", s.kickKeys)
	group.POST("/kick/mids", s.kickMids)
	group.GET("/online/top", s.onlineTop)
	group.GET("/online/room", s.onlineRoom)
	group.GET("/online/room/audiences", s.onlineRoomAudiences)
	group.GET("/online/total", s.onlineTotal)
	group.GET("/nodes/weighted", s.nodesWeighted)
	group.GET("/nodes/instances", s.nodesInstances)
}

// Close close the server.
func (s *Server) Close() {
	if s.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.httpSrv.Shutdown(ctx); err != nil {
			log.Errorf("http server shutdown error(%v)", err)
		}
	}
}
