package main

import (
	"context"
	"github.com/graceful-shutdown-demo/http"
	"log"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	ctx := context.Background()

	// Listen for SIGINT or SIGTERM signals
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Initialize and start the HTTP server
	server := http.InitServer(ctx)

	// Wait for shutdown signal
	<-ctx.Done()
	log.Println("Shutdown signal received")

	// Create a new context with a timeout for shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Stop the server gracefully
	http.StopServer(shutdownCtx, server)
	stop()
}
