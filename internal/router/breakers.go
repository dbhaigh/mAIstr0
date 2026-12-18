package router

import (
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
)

// BreakerFailureThreshold is the number of transient failures within the
// failure window that opens a node/model circuit.
const BreakerFailureThreshold = 3

const (
	breakerFailureWindow = 30 * time.Second
	breakerBaseBackoff   = time.Second
	breakerMaxBackoff    = time.Minute
	breakerMaxEntries    = 4096
)

// BreakerSnapshot is the dashboard view of one node/model circuit breaker.
type BreakerSnapshot struct {
	NodeID         string     `json:"node_id"`
	Model          string     `json:"model"`
	State          string     `json:"state"`
	RecentFailures int        `json:"recent_failures"`
	OpenUntil      *time.Time `json:"open_until,omitempty"`
	ProbeInFlight  bool       `json:"probe_in_flight,omitempty"`
}

type circuitBreaker struct {
	state          string
	recentFailures []time.Time
	openCount      int
	openUntil      time.Time
	probeInFlight  bool
	lastFailure    time.Time
}

type circuitBreakers struct {
	// mu protects entries and every circuitBreaker in it. It is a leaf lock.
	mu      sync.Mutex
	entries map[string]*circuitBreaker
	now     func() time.Time
	jitter  func(time.Duration) time.Duration
}

func newCircuitBreakers() *circuitBreakers {
	return &circuitBreakers{
		entries: make(map[string]*circuitBreaker),
		now:     time.Now,
		jitter: func(delay time.Duration) time.Duration {
			jittered := time.Duration(float64(delay) * (0.8 + rand.Float64()*0.4))
			return min(jittered, breakerMaxBackoff)
		},
	}
}

func (b *circuitBreakers) eligible(nodeID, model string) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entries[PairKey(nodeID, strings.ToLower(strings.TrimSpace(model)))]
	if entry == nil {
		return true
	}
	b.transitionExpired(entry, b.now())
	return entry.state != "open" && (entry.state != "half_open" || !entry.probeInFlight)
}

func (b *circuitBreakers) acquire(nodeID, model string) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entries[PairKey(nodeID, strings.ToLower(strings.TrimSpace(model)))]
	if entry == nil {
		return true
	}
	b.transitionExpired(entry, b.now())
	if entry.state != "half_open" {
		return entry.state != "open"
	}
	if entry.probeInFlight {
		return false
	}
	entry.probeInFlight = true
	return true
}

func (b *circuitBreakers) releaseProbe(nodeID, model string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entries[PairKey(nodeID, strings.ToLower(strings.TrimSpace(model)))]
	if entry != nil && entry.state == "half_open" {
		entry.probeInFlight = false
	}
}

func (b *circuitBreakers) recordFailure(nodeID, model string) {
	if b == nil {
		return
	}
	key := PairKey(nodeID, strings.ToLower(strings.TrimSpace(model)))
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entryForUpdate(key, now)
	if entry == nil {
		return
	}
	b.pruneFailures(entry, now)
	entry.lastFailure = now
	if entry.state == "half_open" {
		entry.recentFailures = append(entry.recentFailures, now)
		b.open(entry, now)
		return
	}
	entry.recentFailures = append(entry.recentFailures, now)
	if entry.state != "open" && len(entry.recentFailures) >= BreakerFailureThreshold {
		entry.openCount = 1
		b.open(entry, now)
	}
}

func (b *circuitBreakers) recordSuccess(nodeID, model string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	delete(b.entries, PairKey(nodeID, strings.ToLower(strings.TrimSpace(model))))
	b.mu.Unlock()
}

func (b *circuitBreakers) recordHealthyResponse(nodeID, model string) {
	if b == nil {
		return
	}
	key := PairKey(nodeID, strings.ToLower(strings.TrimSpace(model)))
	b.mu.Lock()
	defer b.mu.Unlock()
	if entry := b.entries[key]; entry != nil && entry.state == "half_open" {
		delete(b.entries, key)
	}
}

func (b *circuitBreakers) snapshot(nodes []cluster.NodeStatus) []BreakerSnapshot {
	if b == nil {
		return []BreakerSnapshot{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	result := make([]BreakerSnapshot, 0)
	seen := make(map[string]bool)
	for _, node := range nodes {
		for _, model := range node.Models {
			modelName := strings.TrimSpace(model.Name)
			if modelName == "" {
				continue
			}
			key := PairKey(node.ID, strings.ToLower(modelName))
			if seen[key] {
				continue
			}
			seen[key] = true
			item := BreakerSnapshot{NodeID: node.ID, Model: modelName, State: "closed"}
			if entry := b.entries[key]; entry != nil {
				b.transitionExpired(entry, now)
				b.pruneFailures(entry, now)
				item.State = entry.state
				item.RecentFailures = len(entry.recentFailures)
				item.ProbeInFlight = entry.probeInFlight
				if entry.state == "open" {
					openUntil := entry.openUntil.UTC()
					item.OpenUntil = &openUntil
				}
			}
			result = append(result, item)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].NodeID != result[j].NodeID {
			return result[i].NodeID < result[j].NodeID
		}
		return strings.ToLower(result[i].Model) < strings.ToLower(result[j].Model)
	})
	return result
}

// PairKey returns the key that identifies one node/model dispatch pair. The
// router's breakers key on it, and dispatch retries use it to track which
// pairs a request has already tried.
func PairKey(nodeID, model string) string { return nodeID + "\x00" + model }

// IsTransientFailure reports whether a router failure class counts toward
// opening the node/model circuit breaker.
func IsTransientFailure(class string) bool {
	switch class {
	case "node_unavailable", "transport", "timeout", "time_to_first_byte_timeout",
		"idle_stream_timeout", "upstream_5xx", "rate_limit", "stale_model",
		"upstream_read", "stream_interrupted":
		return true
	default:
		return false
	}
}

func (b *circuitBreakers) entryForUpdate(key string, now time.Time) *circuitBreaker {
	if entry := b.entries[key]; entry != nil {
		return entry
	}
	for oldKey, entry := range b.entries {
		b.pruneFailures(entry, now)
		if entry.state == "closed" && len(entry.recentFailures) == 0 {
			delete(b.entries, oldKey)
		}
	}
	if len(b.entries) >= breakerMaxEntries {
		return nil
	}
	entry := &circuitBreaker{state: "closed"}
	b.entries[key] = entry
	return entry
}

func (b *circuitBreakers) transitionExpired(entry *circuitBreaker, now time.Time) {
	if entry.state == "open" && !now.Before(entry.openUntil) {
		entry.state = "half_open"
		entry.probeInFlight = false
	}
}

func (b *circuitBreakers) pruneFailures(entry *circuitBreaker, now time.Time) {
	first := 0
	for first < len(entry.recentFailures) && now.Sub(entry.recentFailures[first]) > breakerFailureWindow {
		first++
	}
	if first > 0 {
		entry.recentFailures = append([]time.Time(nil), entry.recentFailures[first:]...)
	}
	if entry.state == "closed" && len(entry.recentFailures) < BreakerFailureThreshold {
		entry.openCount = 0
	}
}

func (b *circuitBreakers) open(entry *circuitBreaker, now time.Time) {
	entry.state = "open"
	entry.probeInFlight = false
	if entry.openCount < 1 {
		entry.openCount = 1
	}
	delay := breakerBaseBackoff
	for i := 1; i < entry.openCount && delay < breakerMaxBackoff; i++ {
		delay = min(delay*2, breakerMaxBackoff)
	}
	if b.jitter != nil {
		delay = b.jitter(delay)
	}
	delay = min(delay, breakerMaxBackoff)
	entry.openUntil = now.Add(delay)
	entry.openCount++
}
