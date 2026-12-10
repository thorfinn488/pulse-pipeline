package ingest

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"sync"

	"pulse-pipeline/go-collector/internal/store"
)

const maxFrameBytes = 10 * 1024 * 1024 // 10 MiB safety limit

// Batch matches the JSON payload sent by the Rust agent.
type Batch struct {
	AgentID string           `json:"agent_id"`
	Events  []store.LogEvent `json:"events"`
}

// Server accepts length-prefixed TCP frames and processes them via a worker pool.
type Server struct {
	addr    string
	workers int
	store   *store.RingBuffer
	queue   chan Batch
	conns   map[net.Conn]struct{}
	connMu  sync.Mutex
	connWG  sync.WaitGroup
}

// NewServer creates a new TCP ingestion server.
func NewServer(addr string, workers, queueSize int, st *store.RingBuffer) *Server {
	return &Server{
		addr:    addr,
		workers: workers,
		store:   st,
		queue:   make(chan Batch, queueSize),
		conns:   make(map[net.Conn]struct{}),
	}
}

// Run starts the worker pool and TCP listener until ctx is cancelled.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	defer ln.Close()

	var wg sync.WaitGroup
	for i := 0; i < s.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range s.queue {
				s.store.PushBatch(batch.Events)
			}
		}()
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	log.Printf("TCP ingestion listening on %s (workers=%d)", s.addr, s.workers)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("accept error: %v", err)
			continue
		}
		s.connMu.Lock()
		s.conns[conn] = struct{}{}
		s.connWG.Add(1)
		s.connMu.Unlock()
		go s.handleConn(ctx, conn)
	}

	s.connMu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.connMu.Unlock()
	s.connWG.Wait()
	close(s.queue)
	wg.Wait()
	return nil
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer s.connWG.Done()
	defer func() {
		s.connMu.Lock()
		delete(s.conns, conn)
		s.connMu.Unlock()
	}()
	defer conn.Close()
	lenBuf := make([]byte, 4)

	for {
		if ctx.Err() != nil {
			return
		}
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				log.Printf("read length error from %s: %v", conn.RemoteAddr(), err)
			}
			return
		}

		frameLen := binary.BigEndian.Uint32(lenBuf)
		if frameLen == 0 || frameLen > maxFrameBytes {
			log.Printf("invalid frame length %d from %s", frameLen, conn.RemoteAddr())
			return
		}

		payload := make([]byte, frameLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			log.Printf("read payload error from %s: %v", conn.RemoteAddr(), err)
			return
		}

		var batch Batch
		if err := json.Unmarshal(payload, &batch); err != nil {
			log.Printf("json unmarshal error: %v", err)
			continue
		}

		select {
		case s.queue <- batch:
		default:
			s.store.TotalDropped.Add(uint64(len(batch.Events)))
		}
	}
}
