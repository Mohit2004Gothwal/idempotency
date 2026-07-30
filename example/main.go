// Command example runs a tiny HTTP server that simulates a "charge card"
// endpoint wrapped in the idempotency middleware. It's meant to be poked
// with curl to see the dedup/conflict/replay behavior directly.
//
//	go run ./example
//
//	# First call executes the handler:
//	curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":500}'
//
//	# Retry with the same key+body: replayed, handler does NOT run again.
//	curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":500}'
//
//	# Same key, different body: rejected as a conflict.
//	curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":999}'
//
//	# No key at all: always executes, no dedup.
//	curl -i -X POST localhost:8080/charge -d '{"amount":500}'
package main

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/yourname/idempotency"
)

func newChargeHandler() http.Handler {
	var chargeCount int64

	charge := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt64(&chargeCount, 1)
		// Simulate a slow downstream call (payment processor) so you can
		// fire concurrent retries against a still-running request.
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"charged": true, "handler_invocation": %d}`, n)
	})

	store := idempotency.NewStore(10000, 24*time.Hour)
	return idempotency.Middleware(store, idempotency.Config{
		WaitTimeout: 5 * time.Second,
	}, charge)
}

func newMux() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/charge", newChargeHandler())
	return mux
}

func main() {
	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", newMux()))
}
