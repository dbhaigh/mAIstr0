package router

import (
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	clientWindow  = time.Minute
	clientIdleTTL = 2 * time.Minute
	clientMaxKeys = 10000
)

type clientLimit struct {
	windowStart time.Time
	requests    int
	active      int
	lastSeen    time.Time
}

type clientLimiter struct {
	// mu protects clients and every clientLimit in it. It is a leaf lock;
	// the rate and concurrency caps are immutable after construction.
	mu                sync.Mutex
	clients           map[string]*clientLimit
	requestsPerMinute int
	maxConcurrent     int
	now               func() time.Time
}

// ClientLimitResult is the outcome of admitting one request under the
// per-client limits. An admitted request has an empty Reason and must call
// Release once it finishes; a rejected request has a Reason ("capacity",
// "concurrency", or "rate") and a RetryAfter hint in seconds.
type ClientLimitResult struct {
	Release    func()
	Reason     string
	RetryAfter int
}

func newClientLimiter(requestsPerMinute, maxConcurrent int) *clientLimiter {
	return &clientLimiter{
		clients:           make(map[string]*clientLimit),
		requestsPerMinute: requestsPerMinute,
		maxConcurrent:     maxConcurrent,
		now:               time.Now,
	}
}

func (l *clientLimiter) acquire(request *http.Request) ClientLimitResult {
	if l == nil || (l.requestsPerMinute == 0 && l.maxConcurrent == 0) {
		return ClientLimitResult{Release: func() {}}
	}
	key := clientKey(request)
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.prune(now)
	client := l.clients[key]
	if client == nil {
		if len(l.clients) >= clientMaxKeys && !l.evictOldestIdle() {
			return ClientLimitResult{Reason: "capacity", RetryAfter: 1}
		}
		client = &clientLimit{windowStart: now}
		l.clients[key] = client
	}
	if now.Before(client.windowStart) || now.Sub(client.windowStart) >= clientWindow {
		client.windowStart = now
		client.requests = 0
	}
	client.lastSeen = now
	if l.maxConcurrent > 0 && client.active >= l.maxConcurrent {
		return ClientLimitResult{Reason: "concurrency", RetryAfter: 1}
	}
	if l.requestsPerMinute > 0 && client.requests >= l.requestsPerMinute {
		retryAfter := int((client.windowStart.Add(clientWindow).Sub(now) + time.Second - 1) / time.Second)
		return ClientLimitResult{Reason: "rate", RetryAfter: max(1, retryAfter)}
	}
	client.requests++
	client.active++
	var once sync.Once
	return ClientLimitResult{Release: func() {
		once.Do(func() {
			l.mu.Lock()
			if current := l.clients[key]; current != nil && current.active > 0 {
				current.active--
				current.lastSeen = l.now()
			}
			l.mu.Unlock()
		})
	}}
}

func (l *clientLimiter) prune(now time.Time) {
	for key, client := range l.clients {
		if client.active == 0 && now.Sub(client.lastSeen) >= clientIdleTTL {
			delete(l.clients, key)
		}
	}
}

func (l *clientLimiter) evictOldestIdle() bool {
	var oldestKey string
	var oldest time.Time
	for key, client := range l.clients {
		if client.active != 0 {
			continue
		}
		if oldestKey == "" || client.lastSeen.Before(oldest) {
			oldestKey = key
			oldest = client.lastSeen
		}
	}
	if oldestKey == "" {
		return false
	}
	delete(l.clients, oldestKey)
	return true
}

func clientKey(request *http.Request) string {
	if request != nil {
		credential := strings.TrimSpace(request.Header.Get("X-API-Key"))
		if credential == "" {
			credential = strings.TrimSpace(request.Header.Get("Authorization"))
		}
		if credential != "" {
			digest := sha256.Sum256([]byte(credential))
			return "key:" + hex.EncodeToString(digest[:])
		}
		host, _, err := net.SplitHostPort(request.RemoteAddr)
		if err != nil {
			host = strings.TrimSpace(request.RemoteAddr)
		}
		if host != "" {
			return "addr:" + host
		}
	}
	return "addr:unknown"
}
