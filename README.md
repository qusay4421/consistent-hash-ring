# consistent-hash-ring

A thread-safe **consistent hash ring** with virtual nodes, written in Go.

Consistent hashing is the data structure behind distributed caches (memcached
clients, Redis Cluster–style sharding), CDNs, and storage systems like Dynamo
and Cassandra. It answers one question well: *given a key, which server owns
it?* — and, crucially, it answers it in a way that survives servers joining and
leaving without reshuffling almost all of your data.

## Why this instead of `hash(key) % N`?

A modulo hash is fine until `N` changes. Add or remove one server and the
divisor changes, so **almost every key moves** — in a cache that means a
near-total miss storm; in a sharded store it means moving most of your data.

Consistent hashing maps both keys *and* servers onto the same circular hash
space `[0, 2^32)`. A key is owned by the first server found walking clockwise
from the key's position. Add a server and only the keys in the arc it lands on
move — about `K / (N+1)` of them. The included demo shows the difference
concretely:

```
Added 1 node -> remapped 11276/100000 keys (11.28%)
Naive `hash % N` would have remapped ~89%
```

## The interesting technical bit

Two things make this implementation more than a textbook sketch:

1. **Virtual nodes for even load.** Naive consistent hashing places each
   server at a single random point, which leaves wildly uneven arc sizes (some
   servers get 3× their share). Each physical node is instead hashed to
   `replicas` points (default 200). More points → the law of large numbers
   smooths arc sizes. The deviation test asserts no node strays more than 15%
   from its fair share across 10 nodes / 100k keys.

2. **Hash choice actually matters.** The first cut used CRC32 and the worst
   node was ~26% off its fair share even with 200 virtual nodes — CRC32's weak
   avalanche on short, near-identical strings (`"0#node-01"`, `"1#node-01"`, …)
   left the points clustered. Switching the default to **FNV-1a** dropped the
   worst-case deviation to ~9% at the same replica count. That gap is measured,
   not assumed — see `TestDistribution`.

Lookups are `O(log V)` (binary search over the sorted ring of `V` virtual
nodes) and the whole structure is guarded by a `sync.RWMutex` so reads run
concurrently.

## API

```go
r := hashring.New(200, nil) // 200 virtual nodes, default FNV-1a hash
r.Add("cache-a", "cache-b", "cache-c")

owner := r.Get("user:42")          // primary node for a key
replicas := r.GetN("user:42", 3)   // 3 distinct nodes, for N-way replication

r.Remove("cache-b")                // only cache-b's arc is remapped
r.Members()                        // sorted list of physical nodes
```

`GetN` walks the ring clockwise and skips repeated physical nodes, so it
returns *distinct* servers — the primitive you'd use to choose a replica set.

A custom hash can be supplied to `New` (any `func([]byte) uint32`).

## Run it

```bash
go run ./cmd/demo                                  # 8 nodes, 100k keys
go run ./cmd/demo -nodes 16 -keys 500000 -replicas 100
```

The demo prints a per-node load bar chart, then adds a node and reports how
many keys were remapped.

## Test it

```bash
go test ./...          # full suite
go test -race ./...    # with the race detector (verifies the locking)
go test -v ./...       # see the measured distribution / remapping numbers
go test -bench=. ./... # lookup benchmark
```

The suite covers determinism, even distribution, the minimal-remapping
property (the whole point of consistent hashing), `GetN` distinctness and
clamping, edge cases, and a concurrent reader/writer stress test run under
`-race`.

## Layout

```
ring.go        # the Ring: Add / Remove / Get / GetN / Members
ring_test.go   # tests + benchmark
cmd/demo/      # CLI visualization of load balance + remapping
```
