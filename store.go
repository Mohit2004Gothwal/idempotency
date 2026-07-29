package idempotency

import (
	"container/list"
	"sync"
	"time"
)

// entryState tracks where a stored idempotency key is in its lifecycle.
type entryState int

const (
	statePending entryState = iota
	stateCompleted
)

// entry is the record kept per idempotency key.
//
// While pending, concurrent retries block on done until the first
// execution finishes. Once completed, the recorded response is replayed
// verbatim to any request presenting the same key and fingerprint.
type entry struct {
	fingerprint string // hash of method+path+body, detects key reuse across different requests
	state       entryState
	failed      bool // set if the original execution panicked; entry is not replayed
	done        chan struct{}

	status int
	header map[string][]string
	body   []byte

	expiresAt time.Time
	elem      *list.Element // position in the LRU list, keyed by idempotency key
}

// Store holds idempotency records in memory for a single process.
//
// It is bounded on two axes: a wall-clock TTL (entries older than ttl are
// treated as absent) and a capacity (the least-recently-used entry is
// evicted once the map would exceed it). Both are necessary — TTL alone
// doesn't bound memory under sustained load within the TTL window, and
// capacity alone would evict live, still-relevant keys under a burst.
type Store struct {
	mu       sync.Mutex
	ttl      time.Duration
	capacity int
	entries  map[string]*entry
	lru      *list.List // front = most recently used
}

// NewStore creates a Store bounded by capacity entries and ttl.
func NewStore(capacity int, ttl time.Duration) *Store {
	if capacity <= 0 {
		capacity = 10000
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &Store{
		ttl:      ttl,
		capacity: capacity,
		entries:  make(map[string]*entry),
		lru:      list.New(),
	}
}

// outcome is what a caller (original or waiting retry) needs to respond.
type outcome int

const (
	outcomeExecute  outcome = iota // caller must run the handler; it now owns the key
	outcomeReplay                  // a completed response is ready to replay
	outcomeWait                    // another request is in flight; wait on entry.done
	outcomeConflict                // same key, different request
)

// begin looks up key, evicting it first if expired. If absent, it creates
// a pending entry and returns outcomeExecute — the caller now owns
// completing (or failing) that entry. Otherwise it compares fingerprints
// and returns outcomeReplay, outcomeWait, or outcomeConflict.
func (s *Store) begin(key, fingerprint string) (*entry, outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if e, ok := s.entries[key]; ok {
		if time.Now().After(e.expiresAt) && e.state == stateCompleted {
			s.removeLocked(key)
		} else {
			if e.fingerprint != fingerprint {
				return nil, outcomeConflict
			}
			s.lru.MoveToFront(e.elem)
			switch e.state {
			case stateCompleted:
				return e, outcomeReplay
			default:
				return e, outcomeWait
			}
		}
	}

	e := &entry{
		fingerprint: fingerprint,
		state:       statePending,
		done:        make(chan struct{}),
	}
	e.elem = s.lru.PushFront(key)
	s.entries[key] = e
	s.evictOverCapacityLocked()
	return e, outcomeExecute
}

// complete records a successful response on entry and wakes any waiters.
func (s *Store) complete(key string, e *entry, status int, header map[string][]string, body []byte) {
	s.mu.Lock()
	e.state = stateCompleted
	e.status = status
	e.header = header
	e.body = body
	e.expiresAt = time.Now().Add(s.ttl)
	s.mu.Unlock()
	close(e.done)
}

// fail marks entry as failed (handler panicked) and removes it so a
// retry can re-execute from scratch, per the replay-vs-reexecute policy
// in DESIGN.md.
func (s *Store) fail(key string, e *entry) {
	s.mu.Lock()
	e.failed = true
	s.removeLocked(key)
	s.mu.Unlock()
	close(e.done)
}

func (s *Store) removeLocked(key string) {
	if e, ok := s.entries[key]; ok {
		s.lru.Remove(e.elem)
		delete(s.entries, key)
	}
}

func (s *Store) evictOverCapacityLocked() {
	for len(s.entries) > s.capacity {
		back := s.lru.Back()
		if back == nil {
			return
		}
		s.lru.Remove(back)
		delete(s.entries, back.Value.(string))
	}
}
