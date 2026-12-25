package router

import (
	"sync"
	"time"
)

// Event is one router request lifecycle event. Its JSON form is part of the
// router events and dashboard snapshot responses.
type Event struct {
	RequestID         string    `json:"request_id"`
	AttemptID         string    `json:"attempt_id,omitempty"`
	Phase             string    `json:"phase"`
	Timestamp         time.Time `json:"timestamp"`
	NodeID            string    `json:"node_id,omitempty"`
	Model             string    `json:"model,omitempty"`
	Engine            string    `json:"engine,omitempty"`
	QueueMs           int64     `json:"queue_ms,omitempty"`
	TimeToFirstByteMs int64     `json:"time_to_first_byte_ms,omitempty"`
	DurationMs        int64     `json:"-"`
	Status            int       `json:"status,omitempty"`
	FailureClass      string    `json:"failure_class,omitempty"`
}

// eventLog is a bounded, append-most-recent event log. Events are retained in
// arrival order; once the log is full the oldest event is overwritten. It uses
// a fixed-size ring buffer so append is amortized O(1) under the mutex: the
// previous implementation copy-compacted the whole slice on every append once
// full, which held the global mutex for O(capacity) memmove per event and showed
// up as ~12% of blocking time in the concurrent-stream benchmark profile.
//
// count is the number of events appended so far (may exceed capacity); head is
// the ring slot of the oldest retained event.
type eventLog struct {
	// mu protects the ring buffer fields; callers must not hold it while doing I/O.
	mu       sync.RWMutex
	capacity int
	count    int64
	head     int
	events   []Event
}

func newEventLog(capacity int) *eventLog {
	if capacity <= 0 {
		return &eventLog{}
	}
	return &eventLog{capacity: capacity, events: make([]Event, capacity)}
}

func (l *eventLog) append(event Event) {
	if l == nil || l.capacity <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events[l.head] = event
	l.head = (l.head + 1) % l.capacity
	l.count++
}

func (l *eventLog) snapshot() []Event {
	if l == nil || l.capacity <= 0 {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	n := l.count
	if n > int64(l.capacity) {
		n = int64(l.capacity)
	}
	out := make([]Event, 0, n)
	// The oldest retained event sits at (head - n + capacity) % capacity.
	start := (l.head - int(n) + l.capacity*2) % l.capacity
	if start+int(n) <= l.capacity {
		out = append(out, l.events[start:start+int(n)]...)
	} else {
		first := l.capacity - start
		out = append(out, l.events[start:l.capacity]...)
		out = append(out, l.events[:int(n)-first]...)
	}
	return out
}
