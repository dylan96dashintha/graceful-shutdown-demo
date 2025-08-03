package http

import (
	"github.com/gin-gonic/gin"
	"log"
	"net/http"
	"time"
)

func PingService(c *gin.Context) {
	log.Println("PingService")
	time.Sleep(1 * time.Minute)
	log.Println("PingService - after sleep")
	w := c.Writer
	w.WriteHeader(http.StatusOK)
}
