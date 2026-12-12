package http

import (
	"context"

	"github.com/gin-gonic/gin"
)

func (s *Server) onlineTop(c *gin.Context) {
	var arg struct {
		Type  string `form:"type" binding:"required"`
		Limit int    `form:"limit" binding:"required"`
	}
	if err := c.BindQuery(&arg); err != nil {
		errors(c, RequestErr, err.Error())
		return
	}
	res, err := s.logic.OnlineTop(c, arg.Type, arg.Limit)
	if err != nil {
		result(c, nil, RequestErr)
		return
	}
	result(c, res, OK)
}

func (s *Server) onlineRoom(c *gin.Context) {
	var arg struct {
		Type  string   `form:"type" binding:"required"`
		Rooms []string `form:"rooms" binding:"required"`
	}
	if err := c.BindQuery(&arg); err != nil {
		errors(c, RequestErr, err.Error())
		return
	}
	res, err := s.logic.OnlineRoom(c, arg.Type, arg.Rooms)
	if err != nil {
		result(c, nil, RequestErr)
		return
	}
	result(c, res, OK)
}

func (s *Server) onlineTotal(c *gin.Context) {
	ipCount, connCount := s.logic.OnlineTotal(context.TODO())
	res := map[string]interface{}{
		"ip_count":   ipCount,
		"conn_count": connCount,
	}
	result(c, res, OK)
}

func (s *Server) onlineRoomAudiences(c *gin.Context) {
	var arg struct {
		Type   string `form:"type" binding:"required"`
		Room   string `form:"room" binding:"required"`
		Offset int    `form:"offset"`
		Limit  int    `form:"limit"`
	}
	if err := c.ShouldBindQuery(&arg); err != nil {
		errors(c, RequestErr, err.Error())
		return
	}
	mids, total, err := s.logic.OnlineRoomAudiences(c.Request.Context(), arg.Type, arg.Room, arg.Offset, arg.Limit)
	if err != nil {
		errors(c, ServerErr, err.Error())
		return
	}
	result(c, map[string]interface{}{
		"mids":  mids,
		"total": total,
	}, OK)
}
