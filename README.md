# go-worker-pool

A bounded concurrent work queue that drives a fixed-size worker pool, written in
Go with only the standard library. Producers block when the queue is full
(backpressure). After `Close`, every accepted item is processed exactly once,
then the workers exit and `Wait` returns.

## Requirements

Go 1.24.7 or later (see `go.mod`). No third-party dependencies.

## Build, run, test

```sh
go build ./...
go run ./cmd/demo                     # 4 workers, queue 10, 3 producers, 1000 items
go run ./cmd/demo -workers 8 -queue 5 -producers 4 -items 5000 -delay 2ms
go test -v ./...
go test -race -count=100 ./...        # tests under the race detector, 100 times
go run -race ./cmd/demo
```

The demo prints the configuration, the processed count and sum next to the
expected values, and the wall time. It exits with status 1 on a mismatch.
`-delay` simulates work per item, so producers outpace workers and the queue fills.

## Synchronization design

The queue is a buffered channel of capacity Q: a send blocks while it is full
and a receive blocks while it is empty, so there is no busy-waiting. N worker
goroutines `range` over the channel and are tracked by a `sync.WaitGroup`,
which is what `Wait` blocks on. A `sync.RWMutex` guards the `closed` flag and
the closing of the channel: `Submit` holds the read lock across the check and
the send, so many producers can send at once, while `Close` takes the write
lock, so the channel is never closed during a send. A separate `sync.Mutex`
guards `sum` and `count` together, so `Results` always returns a consistent pair.

## Trade-offs and assumptions

- The process function must be safe for concurrent use, return in finite time,
  and not call `Submit`, `Close` or `Wait` on its own pool. A panic in it is not
  recovered.
- `Close` waits for `Submit` calls that are already blocked on a full queue, so
  their items are queued and processed. Later calls return `ErrClosed`.
  If workers are slow, `Close` is slow too.
- `Wait` returns only after `Close`. `Close` is idempotent.
- Memory is bounded by Q queued items, N items in progress, and one pending item
  per blocked producer, independent of how many items are submitted.
- One mutex for the aggregate was chosen for simplicity over atomics or
  per-worker counters. Items are `int` and results are `int64`.
- Tests support the reasoning but do not prove it. The Submit/Close race test
  is probabilistic: it cannot observe a producer parked inside the channel send
  without hooks in the pool code, so it is meant to be run many times.

## Possible bottlenecks (not measured)

Every worker takes `resultMu` once per item, and all producers and workers go
through the channel's internal lock. With very short work per item and many
workers, these are the likely contention points.

## With more time

- A benchmark across several values of N, to measure contention instead of estimating it.
- Per-worker partial sums merged at the end, if `resultMu` turns out to be the bottleneck.
- Shutdown with a timeout or `context`, and error and panic handling for the process function.
- A generic item and result type instead of `int` and `int64`.
