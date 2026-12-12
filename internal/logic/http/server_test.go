package http

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dej4vu/goim/internal/logic/conf"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
)

func TestAuthMiddlewareAndHealthz(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	s := &Server{
		engine: engine,
		c: &conf.HTTPServer{
			AuthToken: "internal-secret-token",
		},
	}
	s.initRouter()

	// /healthz does not require auth
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	s.Handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	// /goim/* without token returns 401
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/goim/kick/mids?mids=1", nil)
	s.Handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusUnauthorized, w.Code)

	// /goim/* with wrong token returns 401
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/goim/kick/mids?mids=1", nil)
	req.Header.Set("X-Goim-Token", "wrong")
	s.Handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusUnauthorized, w.Code)

	// /goim/* with valid Bearer token passes middleware (reaches handler ShouldBindQuery validation -> 200 with RequestErr)
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/goim/kick/mids", nil)
	req.Header.Set("Authorization", "Bearer internal-secret-token")
	s.Handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), `"code":-400`)
}
