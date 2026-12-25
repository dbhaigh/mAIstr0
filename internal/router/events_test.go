package router

import (
	"sync"
	"testing"
	"time"
)

func TestEventLogRetainsNewestEventsInOrder(t *testing.T) {
	log := newEventLog(3)
	for i := range 5 {
		log.append(Event{RequestID: "req", Phase: "phase", Timestamp: time.Unix(int64(i), 0)})
	}
	events := log.snapshot()
	if len(events) != 3 {
		t.Fatalf("snapshot length = %d, want capacity 3", len(events))
	}
	for i, want := range []int64{2, 3, 4} {
		if events[i].Timestamp.Unix() != want {
			t.Fatalf("event %d timestamp = %d, want %d (oldest-first newest-retained)", i, events[i].Timestamp.Unix(), want)
		}
	}
}

func TestEventLogSnapshotIsIndependentCopy(t *testing.T) {
	log := newEventLog(4)
	log.append(Event{RequestID: "a"})
	snapshot := log.snapshot()
	snapshot[0].RequestID = "mutated"
	if log.snapshot()[0].RequestID != "a" {
		t.Fatal("snapshot exposed internal state")
	}
}

func TestEventLogAppendIsAmortizedConstantTime(t *testing.T) {
	const capacity = 200
	log := newEventLog(capacity)
	// Warm the log past capacity so compaction would run on every append.
	for range capacity * 2 {
		log.append(Event{RequestID: "warm"})
	}
	start := time.Now()
	for range 100000 {
		log.append(Event{RequestID: "measure"})
	}
	elapsed := time.Since(start)
	// A ring buffer appends in O(1) (~3 ns/append); the copy-compacting log does
	// an O(capacity) memmove under the mutex on every append once the log is
	// full (~305 ns/append measured without the race detector). Race
	// instrumentation multiplies per-lock-op cost (~30x here: 56 ms ring vs
	// 1.66 s compaction for 100k appends), so the threshold widens under -race.
	// Both thresholds keep >25x margin over the ring-buffer cost and fail
	// decisively on the unchanged copy-compacting log.
	limit := 10 * time.Millisecond
	if raceDetectorOn {
		limit = 500 * time.Millisecond
	}
	if elapsed > limit {
		t.Fatalf("100000 appends took %v (limit %v); append is not amortized O(1) (capacity-%d compaction per append)", elapsed, limit, capacity)
	}
}

func TestEventLogAppendIsConcurrentSafe(t *testing.T) {
	log := newEventLog(1000)
	const writers = 8
	const perWriter = 500
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				log.append(Event{RequestID: "concurrent", Timestamp: time.Unix(int64(w*perWriter+i), 0)})
			}
		}()
	}
	wg.Wait()
	events := log.snapshot()
	if len(events) != 1000 {
		t.Fatalf("snapshot length = %d, want capacity 1000", len(events))
	}
}