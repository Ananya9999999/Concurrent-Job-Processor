package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"concurrent-job-processor/internal/api"
	"concurrent-job-processor/internal/job"
	"concurrent-job-processor/internal/worker"
)

func main() {
	logger := log.New(os.Stdout, "[job-server] ", log.LstdFlags|log.Lmicroseconds)

	manager := job.NewManager(100)
	pool := worker.NewPool(manager, 4, logger)

	// The signal context stops the HTTP server from accepting new work.
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool.Start()

	handler := api.NewHandler(manager)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		logger.Println("HTTP server listening on http://localhost:8080")
		serverErr <- server.ListenAndServe()
	}()

	select {
	case <-signalCtx.Done():
		logger.Println("shutdown signal received")
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Printf("HTTP server error: %v", err)
		}
	}

	// Stop accepting requests before closing the jobs channel. This avoids
	// sending to a closed channel while an HTTP handler is submitting a job.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Printf("HTTP shutdown error: %v", err)
		_ = server.Close()
	}

	// Closing the queue tells workers to finish queued jobs and then exit.
	manager.CloseQueue()
	pool.Wait()
	logger.Println("shutdown complete")
}
