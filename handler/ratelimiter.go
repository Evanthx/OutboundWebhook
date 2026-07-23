package handler

import (
	"sync"
	"time"
)

// rateLimitWindow is how long a key stays rate-limited after a 429, and the
// upper bound the workflow waits between attempts. A single live entry blocks all
// callers for this window, so the endpoint is probed at most about once per window.
const rateLimitWindow = time.Minute

// limiter is an in-process, TTL-based rate-limit cache shared by the handler
// worker's single activity: a key is "limited" until its entry expires. It also
// tracks the workflows waiting on each key so a successful call can wake them
// early. It is intentionally NOT durable and NOT shared across worker processes —
// see the README for this sample's known limitation.

// Short version - ideally this would be stored in a durable cache. But we still get
// huge amounts of value with a local cache, and it's simple to implement. We
// can stick with this, or move to a central durable cache as desired.

// This tracks workers and signals them once the cache is freed up. That might not scale well,
// how many workflow IDs would we store? So this can change to just having the workers see when
// the cache is going to free up and wake up five minutes after that (or in a window around then
// so they don't all wake at once.) This can just keep a few worker IDs and fire those off
// to see if the rate limit has been lifted, everything else will just fire off as they wake up.
// That way we can test a single worker to see if the rate limit has been lifted in a controlled
// way, and not just open the flood gates and see what might happen.
type limiter struct {
	mu      sync.Mutex
	ttl     time.Duration
	until   map[string]time.Time // key -> time the entry expires
	waiters map[string][]string  // key -> workflow IDs waiting to retry
}

func newLimiter(ttl time.Duration) *limiter {
	return &limiter{
		ttl:     ttl,
		until:   make(map[string]time.Time),
		waiters: make(map[string][]string),
	}
}

// limited reports whether key has a live (unexpired) entry as of now. Expired
// entries are evicted lazily. Waiters are left intact (they are cleared on a
// successful call or replaced when the key is marked again).
func (l *limiter) limited(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	exp, ok := l.until[key]
	if !ok {
		return false
	}
	if !now.Before(exp) { // now >= exp: expired
		delete(l.until, key)
		return false
	}
	return true
}

// mark starts a fresh TTL window for key and registers waiterID (used on a 429).
func (l *limiter) mark(key string, now time.Time, waiterID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.until[key] = now.Add(l.ttl)
	l.addWaiterLocked(key, waiterID)
}

// wait registers waiterID without changing the expiry (used when gating on a
// still-live entry, so a new caller does not extend the window).
func (l *limiter) wait(key, waiterID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.addWaiterLocked(key, waiterID)
}

func (l *limiter) addWaiterLocked(key, waiterID string) {
	for _, w := range l.waiters[key] {
		if w == waiterID {
			return
		}
	}
	l.waiters[key] = append(l.waiters[key], waiterID)
}

// clear removes any entry and waiters for key, returning the waiter IDs to signal.
func (l *limiter) clear(key string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.until, key)
	waiters := l.waiters[key]
	delete(l.waiters, key)
	return waiters
}
