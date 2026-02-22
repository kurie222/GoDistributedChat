package router

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/http/handler"
	"github.com/kurie222/GoDistributedChat/internal/http/middleware"
)

type Handlers struct {
	Auth *handler.AuthHandler
	Chat *handler.ChatHandler
	WS   *handler.WSHandler
}

func New(h Handlers, jwtSecret string, cacheStore cache.Store) *gin.Engine {
	r := gin.Default()
	r.Use(middleware.RequestID())
	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })

	v1 := r.Group("/api/v1")
	{
		v1.POST("/auth/register", h.Auth.Register)
		v1.POST("/auth/login", h.Auth.Login)
	}

	authGroup := v1.Group("")
	authGroup.Use(middleware.JWT(jwtSecret, cacheStore))
	{
		authGroup.POST("/auth/logout", h.Auth.Logout)
		authGroup.POST("/chat/send", h.Chat.Send)
		authGroup.GET("/chat/history", h.Chat.History)
		authGroup.GET("/ws", h.WS.Connect)
	}
	return r
}
