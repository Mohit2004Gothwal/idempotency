package idempotency

import (
	"bytes"
	"io"
	"net/http"
	"time"
)

const (
	// HeaderKey is the header clients set to make a request idempotent.
	HeaderKey = "Idempotency-Key"

	// HeaderReplayed is set on responses served from the cache instead of
	// re-running the handler, so clients/operators can tell the two apart.
	HeaderReplayed = "Idempotent-Replayed"
)

// Config controls middleware behavior beyond the store's own capacity/TTL.
type Config struct {
	// WaitTimeout bounds how long a retry will block for an in-flight
	// original request before giving up and returning 409. Zero means
	// wait indefinitely (bounded only by the request's own context).
	WaitTimeout time.Duration
}

// Middleware wraps next so that requests carrying an Idempotency-Key
// header are deduplicated against store. Requests without the header
// pass through untouched — idempotency is opt-in per request, not
// forced on every POST.
func Middleware(store *Store, cfg Config, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(HeaderKey)
		if key == "" {
			next.ServeHTTP(w, r)
			return
		}

		var bodyBytes []byte
		if r.Body != nil {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "failed to read request body", http.StatusBadRequest)
				return
			}
			bodyBytes = b
			r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		}
		fp := fingerprint(r.Method, r.URL.Path, bodyBytes)

		e, out := store.begin(key, fp)
		switch out {
		case outcomeConflict:
			http.Error(w, "idempotency key reused with a different request", http.StatusConflict)
			return

		case outcomeReplay:
			w.Header().Set(HeaderReplayed, "true")
			writeTo(w, e.header, e.status, e.body)
			return

		case outcomeWait:
			if !waitFor(r, e.done, cfg.WaitTimeout) {
				http.Error(w, "a request with this idempotency key is still in progress", http.StatusConflict)
				return
			}
			if e.failed {
				http.Error(w, "the original request failed before completing; retry", http.StatusInternalServerError)
				return
			}
			w.Header().Set(HeaderReplayed, "true")
			writeTo(w, e.header, e.status, e.body)
			return

		case outcomeExecute:
			rec := newRecorder()
			defer func() {
				if p := recover(); p != nil {
					store.fail(key, e)
					panic(p) // preserve the panic for outer recovery/logging middleware
				}
			}()
			next.ServeHTTP(rec, r)
			store.complete(key, e, rec.status, rec.header, rec.body)
			writeTo(w, rec.header, rec.status, rec.body)
		}
	})
}

// waitFor blocks until done closes, the request's context is cancelled,
// or timeout elapses (if positive). It returns true only if done closed.
func waitFor(r *http.Request, done <-chan struct{}, timeout time.Duration) bool {
	if timeout <= 0 {
		select {
		case <-done:
			return true
		case <-r.Context().Done():
			return false
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return false
	}
}
