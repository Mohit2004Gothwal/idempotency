# DESIGN.md

An idempotency-key middleware for HTTP POST endpoints. In-memory, single node.

## 1. Retry arrives while the first execution is still running

**Decision:** the retry blocks on the same in-flight execution and receives its
result once it completes (`outcomeWait` in `store.go`, implemented with a
`chan struct{}` per entry that's closed on completion). A `WaitTimeout` bounds
how long a retry will wait before giving up with `409 Conflict`, so a stuck
handler can't hang callers forever.

**Rejected: return 409 "in progress" immediately.** This pushes the coalescing
problem back onto every caller — now *they* have to implement retry-with-backoff
against a signal that says "come back later," which is exactly the complexity
the middleware exists to remove. Waiting is also what most callers actually
want: a synchronous retry hoping for a synchronous answer.

**Rejected: kill and restart the first execution.** Cancelling in-flight work
because a retry showed up is far more dangerous than waiting for it — the
first execution may already have committed a side effect (charged a card),
and racing two copies of the same handler is exactly what idempotency keys
exist to prevent.

## 2. Same key, different body or route

**Decision:** compute a fingerprint (`sha256(method, path, body)`) and store it
alongside the response. Any request presenting a known key with a different
fingerprint gets `409 Conflict` and the handler never runs
(`outcomeConflict`).

**Rejected: replay the cached response anyway.** Silently returning the old
response for a request with a different body is worse than an error — it
looks like success while doing something other than what was asked, and the
caller has no way to detect the mismatch.

**Rejected: hash the key alone and ignore the request shape.** This is the
common naive implementation, and it's a foot-gun: a client bug that reuses a
key across two different logical operations (e.g. two different orders) gets
masked instead of surfaced.

## 3. What replays vs. what re-executes on failure

**Decision:** the contract is about *did the handler run to completion*, not
*was the result "good"*. Any response the handler returns normally — 200, 422,
500 written deliberately by handler logic, whatever — is a completed,
cacheable outcome and replays on retry. Only a **panic** (the handler didn't
produce a response at all) is treated as "did not happen": the entry is
deleted, the waiting/next request gets a 500 telling it to retry, and the
*next* attempt re-executes from scratch.

This means: if your handler validates the card number and deliberately writes
`422 invalid card`, retries get that same `422` forever — which is correct,
because re-running it wouldn't produce a different answer and the client
already saw and can act on that response. If your handler panics mid-way
through (nil pointer, downstream driver panic), nothing was decided, so a
retry should get a clean shot at it.

**Rejected: cache only 2xx responses.** This silently changes the operation's
semantics on every non-2xx response — the client believes retries are safe
under one key, but a retry after a 422 would re-run the handler and could
produce a *different* 4xx or worse, a 2xx, for a request the client already
gave up on. That's a worse contract than "the key means what it says."

**Rejected: treat any non-2xx as "allow re-execution."** Same problem in the
other direction, and worse for real payment/order use cases: a legitimate
"insufficient funds" 402 would get retried and potentially double-charge
once funds appear, which is the exact bug idempotency keys are meant to close.

## 4. Bounding memory on one node

**Decision:** two independent bounds, both necessary:
- **TTL** — an entry older than the TTL is treated as absent (lazily, on
  lookup — no background sweeper). Bounds staleness.
- **Capacity + LRU** (`container/list`) — once the map would exceed
  `capacity` entries, the least-recently-used one is evicted. Bounds worst-case
  memory even if TTL is generous or the process gets an abnormal burst.

Lazy TTL expiry (checked on lookup, not a ticking sweep) was chosen over a
background goroutine to avoid an extra goroutine, extra lock contention on a
timer tick, and the class of bugs where the sweeper races the request path.
The tradeoff: an expired entry that's never looked up again just sits in the
LRU until capacity pressure evicts it — acceptable, since it's bounded by
capacity anyway.

**Rejected: TTL only, no capacity bound.** A traffic burst inside the TTL
window (say, a 24h TTL and a spike of unique keys) is unbounded memory until
the TTL catches up. Not acceptable for "memory must be bounded."

**Rejected: capacity only, no TTL.** Under low, steady traffic this works, but
it means an old, cold key gets evicted at the same LRU-driven rate as a
just-created one under load — there's no notion of "this key is done, we don't
need it anymore," so a legitimate slow retry (arriving an hour later, well
within a real client's retry policy) can get evicted by unrelated traffic
sooner than the client's own retry semantics would expect.

## 5. Requests without a key

**Decision:** pass through untouched — no dedup, no fingerprinting, handler
always runs. Idempotency is opt-in per request via the header, not forced.

**Rejected: reject requests without the header (400).** The brief doesn't
specify this is the only entry point into the service, and many real systems
have both idempotent and non-idempotent callers of the same handler code
(internal admin tools, batch jobs). Enforcing the header is a one-line change
at the call site (`if key == "" { http.Error(...); return }`) if a given
deployment wants it — better to leave that as a policy decision made by
whoever wires up the middleware, not bake it into the library.

## 6. Concurrency

Single `sync.Mutex` protects the map + LRU list; per-entry state is only
touched under that lock or via the `done` channel, so there's exactly one
lock to reason about. `go test -race` passes, including a test that fires 10
concurrent requests at a single in-flight handler and 200 concurrent requests
across distinct keys.

**Rejected: a `sync.Map`.** `sync.Map` optimizes for disjoint-key read-heavy
access with rare writes; this workload has every key written at least once and
often read again immediately (the retry), which is the case `sync.Map`'s own
docs recommend against. A plain map + mutex is simpler to reason about here
and the critical sections are tiny (map/list operations only — the handler
itself runs outside the lock).

## What changes with persistence or multiple nodes

- **Persistence:** the entry itself is already a serializable record
  (fingerprint, status, header, body, expiry) — the natural change is
  swapping `Store`'s map for a KV store (Redis, etc.) with a `SETNX`-style
  "claim the key" op replacing `begin`'s pending-entry creation, since that
  claim must now be atomic across processes, not just goroutines.
- **The in-flight coalescing (`outcomeWait`) gets much harder.** A local
  channel can't be waited on from another node. Options: poll the store with
  backoff instead of blocking, or drop synchronous coalescing entirely and
  have concurrent retries on other nodes get an immediate "still processing,
  retry me" response — a real behavior change, not just an implementation
  swap.
- **LRU eviction stops being free.** A local linked list is O(1) under a
  single mutex; a distributed LRU means either a centralized ordering
  structure (Redis' own key expiry/maxmemory-policy) or giving up strict LRU
  for something coarser (TTL-only, or approximate LRU via sampling — Redis
  does this natively).
- **The panic-recovery cleanup (`store.fail`) needs a lease/heartbeat.** On
  one node, a crashed process means the pending entry simply vanishes with the
  process — a retry finds nothing and re-executes cleanly. Across nodes, a
  pending entry can outlive the node that created it (node dies mid-request),
  so a stale pending entry needs an expiry/lease of its own, distinct from the
  TTL on completed entries, or every future retry blocks forever on a
  request that will never finish.
