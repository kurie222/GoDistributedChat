package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/pkg/auth"
	"github.com/kurie222/GoDistributedChat/internal/pkg/response"
)

const userIDKey = "user_id"
const tokenKey = "token"

func UserID(c *gin.Context) uint {
	v, ok := c.Get(userIDKey)
	if !ok {
		return 0
	}
	id, _ := v.(uint)
	return id
}

func Token(c *gin.Context) string {
	v, ok := c.Get(tokenKey)
	if !ok {
		return ""
	}
	s, _ := v.(string)
	return s
}

func JWT(secret string, cacheStore cache.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.GetHeader("Authorization")
		if !strings.HasPrefix(h, "Bearer ") {
			response.Error(c, http.StatusUnauthorized, 40101, "missing token")
			c.Abort()
			return
		}
		token := strings.TrimPrefix(h, "Bearer ")
		if cacheStore != nil {
			if blocked, err := cacheStore.IsBlacklisted(c.Request.Context(), token); err == nil && blocked {
				response.Error(c, http.StatusUnauthorized, 40102, "token revoked")
				c.Abort()
				return
			}
		}
		claims, err := auth.ParseToken(secret, token)
		if err != nil {
			response.Error(c, http.StatusUnauthorized, 40103, "invalid token")
			c.Abort()
			return
		}
		c.Set(userIDKey, claims.UserID)
		c.Set(tokenKey, token)
		c.Next()
	}
}
