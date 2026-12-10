package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestRingBufferWrapAround(t *testing.T) {
	rb := NewRingBuffer(3)
	rb.PushBatch([]LogEvent{
		{Level: "INFO", Message: "1"},
		{Level: "WARN", Message: "2"},
		{Level: "ERROR", Message: "3"},
		{Level: "INFO", Message: "4"},
	})

	got := rb.Recent(10, "")
	if len(got) != 3 {
		t.Fatalf("expected 3 events, got %d", len(got))
	}
	if got[0].Message != "2" || got[2].Message != "4" {
		t.Fatalf("unexpected order: %+v", got)
	}
}

func TestRingBufferLevelFilter(t *testing.T) {
	rb := NewRingBuffer(10)
	rb.PushBatch([]LogEvent{
		{Level: "INFO", Message: "ok"},
		{Level: "ERROR", Message: "fail"},
		{Level: "INFO", Message: "ok2"},
	})

	errs := rb.Recent(10, "ERROR")
	if len(errs) != 1 || errs[0].Message != "fail" {
		t.Fatalf("expected 1 ERROR event, got %+v", errs)
	}
}

func TestRingBufferConcurrent(t *testing.T) {
	rb := NewRingBuffer(100)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				rb.PushBatch([]LogEvent{{Level: "INFO", Message: fmt.Sprintf("%d-%d", id, i)}})
			}
		}(w)
	}
	wg.Wait()

	if rb.TotalReceived.Load() != 400 {
		t.Fatalf("expected 400 total received, got %d", rb.TotalReceived.Load())
	}
}
