package store

import (
	"sync"
	"sync/atomic"
)

// LogEvent represents a single parsed log entry from an agent.
type LogEvent struct {
	Timestamp string `json:"timestamp"`
	Level     string `json:"level"`
	Source    string `json:"source"`
	Message   string `json:"message"`
}

// RingBuffer is a thread-safe, fixed-capacity circular buffer for LogEvents.
type RingBuffer struct {
	mu       sync.RWMutex
	buf      []LogEvent
	capacity int
	head     int
	count    int

	TotalReceived    atomic.Uint64
	TotalDropped     atomic.Uint64
	BatchesProcessed atomic.Uint64
}

// NewRingBuffer creates a RingBuffer with the given maximum capacity.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 1000
	}
	return &RingBuffer{
		buf:      make([]LogEvent, capacity),
		capacity: capacity,
	}
}

// PushBatch appends a slice of events into the ring buffer, overwriting oldest entries when full.
func (r *RingBuffer) PushBatch(events []LogEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, ev := range events {
		r.buf[r.head] = ev
		r.head = (r.head + 1) % r.capacity
		if r.count < r.capacity {
			r.count++
		}
	}
	r.TotalReceived.Add(uint64(len(events)))
	r.BatchesProcessed.Add(1)
}

// Recent returns up to `limit` most recent events in chronological order (oldest -> newest).
func (r *RingBuffer) Recent(limit int, levelFilter string) []LogEvent {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.count == 0 {
		return []LogEvent{}
	}

	out := make([]LogEvent, 0, r.count)
	start := (r.head - r.count + r.capacity) % r.capacity
	for i := 0; i < r.count; i++ {
		idx := (start + i) % r.capacity
		ev := r.buf[idx]
		if levelFilter == "" || ev.Level == levelFilter {
			out = append(out, ev)
		}
	}

	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out
}
