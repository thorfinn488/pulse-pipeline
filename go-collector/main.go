package main

import (
	"context"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"pulse-pipeline/go-collector/internal/ingest"
	"pulse-pipeline/go-collector/internal/store"
)

//go:embed web/*
var webFiles embed.FS

func main() {
	tcpAddr := flag.String("tcp", ":9000", "TCP ingestion listen address")
	httpAddr := flag.String("http", ":8080", "HTTP query/metrics listen address")
	workers := flag.Int("workers", 4, "Number of ingestion worker goroutines")
	capacity := flag.Int("capacity", 5000, "Ring buffer capacity")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rb := store.NewRingBuffer(*capacity)
	srv := ingest.NewServer(*tcpAddr, *workers, 256, rb)

	webContent, err := fs.Sub(webFiles, "web")
	if err != nil {
		log.Fatalf("load dashboard assets: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/logs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n <= 0 {
				http.Error(w, "limit must be a positive integer", http.StatusBadRequest)
				return
			}
			limit = n
		}
		if limit > 500 {
			http.Error(w, "limit must not exceed 500", http.StatusBadRequest)
			return
		}
		level := r.URL.Query().Get("level")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rb.Recent(limit, level))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "pulse_events_received_total %d\n", rb.TotalReceived.Load())
		fmt.Fprintf(w, "pulse_events_dropped_total %d\n", rb.TotalDropped.Load())
		fmt.Fprintf(w, "pulse_batches_processed_total %d\n", rb.BatchesProcessed.Load())
	})
	mux.Handle("/", http.FileServer(http.FS(webContent)))

	httpSrv := &http.Server{
		Addr:              *httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("HTTP API listening on %s", *httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	if err := srv.Run(ctx); err != nil {
		log.Fatalf("TCP server error: %v", err)
	}
	log.Println("Collector shut down cleanly")
}
