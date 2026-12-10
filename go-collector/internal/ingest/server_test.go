package ingest

import (
	"context"
	"encoding/binary"
	"net"
	"testing"

	"pulse-pipeline/go-collector/internal/store"
)

func TestHandleConnReadsLengthPrefixedBatch(t *testing.T) {
	st := store.NewRingBuffer(10)
	s := NewServer("", 1, 1, st)
	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		s.handleConn(context.Background(), serverConn)
		close(done)
	}()

	payload := []byte(`{"agent_id":"agent-1","events":[{"timestamp":"now","level":"INFO","source":"app.log","message":"ready"}]}`)
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	if _, err := clientConn.Write(frame); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	_ = clientConn.Close()
	<-done

	select {
	case batch := <-s.queue:
		if batch.AgentID != "agent-1" {
			t.Fatalf("expected agent-1, got %q", batch.AgentID)
		}
		if len(batch.Events) != 1 || batch.Events[0].Message != "ready" {
			t.Fatalf("unexpected batch: %+v", batch)
		}
	default:
		t.Fatal("handler did not enqueue the decoded batch")
	}
}
