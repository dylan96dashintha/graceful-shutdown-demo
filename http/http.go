package http

import (
	"context"
	"fmt"
	"github.com/gin-gonic/gin"
	"net/http"
)

func InitServer(ctx context.Context) (srv *http.Server) {
	r := gin.Default()
	r.Handle(http.MethodGet, "/ping", PingService)

	server := &http.Server{
		Addr:    "localhost:8080",
		Handler: r,
	}

	go func() {
		err := server.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			panic(err)
		}
	}()

	return server
}

func StopServer(ctx context.Context, server *http.Server) {
	err := server.Shutdown(ctx)
	if err != nil {
		fmt.Println(err)
	}
}
