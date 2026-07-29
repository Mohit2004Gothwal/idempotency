package idempotency

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func handlerCountingCalls(counter *int64, status int, respond string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(counter, 1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(respond))
	})
}

func newTestRequest(key, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/charge", strings.NewReader(body))
	if key != "" {
		req.Header.Set(HeaderKey, key)
	}
	return req
}

func TestSequentialRetrySameKeyReplaysResponse(t *testing.T) {
	var calls int64
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "charged"))

	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newTestRequest("key-1", `{"amount":100}`))
		if w.Code != http.StatusCreated {
			t.Fatalf("attempt %d: got status %d", i, w.Code)
		}
		if w.Body.String() != "charged" {
			t.Fatalf("attempt %d: got body %q", i, w.Body.String())
		}
	}
	if calls != 1 {
		t.Fatalf("handler executed %d times, want 1", calls)
	}
}

func TestSameKeyDifferentBodyConflicts(t *testing.T) {
	var calls int64
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "charged"))

	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, newTestRequest("key-1", `{"amount":100}`))

	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, newTestRequest("key-1", `{"amount":999}`))

	if w2.Code != http.StatusConflict {
		t.Fatalf("got status %d, want 409", w2.Code)
	}
	if calls != 1 {
		t.Fatalf("handler executed %d times, want 1", calls)
	}
}

func TestConcurrentRetriesWhileFirstStillRunningCoalesce(t *testing.T) {
	var calls int64
	release := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&calls, 1)
		<-release
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("charged"))
	})
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, slow)

	const n = 10
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newTestRequest("key-1", `{"amount":100}`))
			codes[i] = w.Code
		}(i)
	}
	time.Sleep(50 * time.Millisecond) // let all goroutines reach the handler/wait
	close(release)
	wg.Wait()

	if calls != 1 {
		t.Fatalf("handler executed %d times concurrently, want 1", calls)
	}
	for i, c := range codes {
		if c != http.StatusCreated {
			t.Fatalf("goroutine %d: got status %d, want 201", i, c)
		}
	}
}

func TestPanicDoesNotCacheAndAllowsReexecution(t *testing.T) {
	var calls int64
	flaky := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt64(&calls, 1)
		if n == 1 {
			panic("boom")
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("charged"))
	})
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, flaky)

	func() {
		defer func() { _ = recover() }()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newTestRequest("key-1", `{"amount":100}`))
	}()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newTestRequest("key-1", `{"amount":100}`))
	if w.Code != http.StatusCreated {
		t.Fatalf("got status %d, want 201 on retry after panic", w.Code)
	}
	if calls != 2 {
		t.Fatalf("handler executed %d times, want 2 (original panicked + retry succeeded)", calls)
	}
}

func TestFailedBusinessResponseIsCachedAndReplayed(t *testing.T) {
	// A definitive 4xx from the handler is a completed response, not a
	// crash — it must replay like any other completed response.
	var calls int64
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusUnprocessableEntity, "invalid card"))

	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newTestRequest("key-1", `{"amount":100}`))
		if w.Code != http.StatusUnprocessableEntity {
			t.Fatalf("attempt %d: got status %d", i, w.Code)
		}
	}
	if calls != 1 {
		t.Fatalf("handler executed %d times, want 1", calls)
	}
}

func TestNoKeyBypassesDedup(t *testing.T) {
	var calls int64
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "charged"))

	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, newTestRequest("", `{"amount":100}`))
	}
	if calls != 3 {
		t.Fatalf("handler executed %d times, want 3 (no key => no dedup)", calls)
	}
}

func TestCapacityEvictsLeastRecentlyUsed(t *testing.T) {
	var calls int64
	store := NewStore(2, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "charged"))

	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("a", "1")) // calls=1, LRU: [a]
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("b", "1")) // calls=2, LRU: [b,a]
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("c", "1")) // calls=3, evicts "a" (LRU), LRU: [c,b]
	if calls != 3 {
		t.Fatalf("calls = %d, want 3", calls)
	}

	// "b" and "c" are still cached — replays, no new executions.
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("b", "1"))
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("c", "1"))
	if calls != 3 {
		t.Fatalf("calls = %d, want 3 (b and c still cached)", calls)
	}

	// "a" was evicted: same key+body now re-executes instead of replaying.
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("a", "1"))
	if calls != 4 {
		t.Fatalf("calls = %d, want 4 (a evicted and re-ran)", calls)
	}
}

func TestTTLExpiryAllowsReexecution(t *testing.T) {
	var calls int64
	store := NewStore(100, 20*time.Millisecond)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "charged"))

	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("key-1", "1"))
	time.Sleep(40 * time.Millisecond)
	h.ServeHTTP(httptest.NewRecorder(), newTestRequest("key-1", "1"))

	if calls != 2 {
		t.Fatalf("calls = %d, want 2 (entry should have expired)", calls)
	}
}

func TestWaitTimeoutReturnsConflictInsteadOfHanging(t *testing.T) {
	release := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.WriteHeader(http.StatusCreated)
	})
	store := NewStore(100, time.Hour)
	h := Middleware(store, Config{WaitTimeout: 20 * time.Millisecond}, slow)

	go h.ServeHTTP(httptest.NewRecorder(), newTestRequest("key-1", "1"))
	time.Sleep(5 * time.Millisecond)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, newTestRequest("key-1", "1"))
	if w.Code != http.StatusConflict {
		t.Fatalf("got %d, want 409 while original still in flight past WaitTimeout", w.Code)
	}
	close(release)
}

func TestManyConcurrentDistinctKeysAllExecute(t *testing.T) {
	var calls int64
	store := NewStore(1000, time.Hour)
	h := Middleware(store, Config{}, handlerCountingCalls(&calls, http.StatusCreated, "ok"))

	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := "key-" + strconv.Itoa(i)
			h.ServeHTTP(httptest.NewRecorder(), newTestRequest(key, "1"))
		}(i)
	}
	wg.Wait()
	if calls != n {
		t.Fatalf("calls = %d, want %d", calls, n)
	}
}
