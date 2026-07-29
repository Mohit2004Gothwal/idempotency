# idempotency

A small Go library that makes HTTP POST handlers safe to retry. Wrap a
handler with `idempotency.Middleware`; clients set an `Idempotency-Key`
header on retries and get the original response back instead of a second
execution.

In-memory, single node, stdlib only. See [DESIGN.md](./DESIGN.md) for the
reasoning behind every decision and what changes for persistence/multi-node.

## Usage

```go
store := idempotency.NewStore(10000, 24*time.Hour) // capacity, TTL

wrapped := idempotency.Middleware(store, idempotency.Config{
    WaitTimeout: 5 * time.Second, // how long a retry waits for an in-flight original
}, myHandler)

mux.Handle("/charge", wrapped)
```

Requests without an `Idempotency-Key` header pass through untouched.

## Try it

```
go run ./example

curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":500}'
curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":500}'  # replayed
curl -i -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":999}'  # 409, body mismatch
```

## Tests

```
go test ./... -race -v
```
