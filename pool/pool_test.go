package pool

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// testTimeout limits asynchronous test waits.
const testTimeout = 5 * time.Second

// Helpers
func identity(item int) int64 { return int64(item) }

// newPool creates a pool and registers cleanup.
func newPool(t *testing.T, workers, queueSize int, process ProcessFunc) *Pool {
	t.Helper()
	p, err := New(workers, queueSize, process)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { closeAndWait(t, p) })
	return p
}

// newGate blocks receivers until opened. Opening is idempotent.
func newGate() (gate <-chan struct{}, open func()) {
	ch := make(chan struct{})
	var once sync.Once
	return ch, func() { once.Do(func() { close(ch) }) }
}

// waitFor waits for a signal with a timeout.
func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// waitGroupWait waits for wg, failing the test after testTimeout.
func waitGroupWait(t *testing.T, wg *sync.WaitGroup, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	waitFor(t, done, what)
}

// closeAndWait closes p and waits for its workers, failing the test after testTimeout.
func closeAndWait(t *testing.T, p *Pool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		p.Close()
		p.Wait()
		close(done)
	}()
	waitFor(t, done, "Close and Wait")
}

// submitAsync runs Submit asynchronously and returns its error channel.
func submitAsync(p *Pool, item int) <-chan error {
	errc := make(chan error, 1)
	go func() { errc <- p.Submit(item) }()
	return errc
}

// requireSubmitted checks that Submit succeeds before the timeout.
func requireSubmitted(t *testing.T, errc <-chan error) {
	t.Helper()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("Submit() error = %v, want nil", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for Submit to return")
	}
}

// checkExactlyOnce verifies no missing, duplicate or unexpected items.
func checkExactlyOnce(t *testing.T, processed map[int]int, want map[int]bool) {
	t.Helper()
	for id := range want {
		switch n := processed[id]; {
		case n == 0:
			t.Errorf("item %d was accepted but never processed", id)
		case n > 1:
			t.Errorf("item %d was processed %d times", id, n)
		}
	}
	for id := range processed {
		if !want[id] {
			t.Errorf("item %d was processed but never accepted", id)
		}
	}
}

// Input validation

func TestNewRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name      string
		workers   int
		queueSize int
		process   ProcessFunc
		wantErr   error
	}{
		{"zero workers", 0, 1, identity, ErrInvalidWorkers},
		{"negative workers", -1, 1, identity, ErrInvalidWorkers},
		{"zero queue size", 1, 0, identity, ErrInvalidQueueSize},
		{"negative queue size", 1, -1, identity, ErrInvalidQueueSize},
		{"nil process", 1, 1, nil, ErrNilProcess},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(tc.workers, tc.queueSize, tc.process)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("New() error = %v, want %v", err, tc.wantErr)
			}
			if p != nil {
				t.Fatal("New() returned a non-nil pool together with an error")
			}
		})
	}
}

// Concurrency and backpressure

func TestWorkersRunConcurrently(t *testing.T) {
	const workers = 4
	started := make(chan struct{}, workers) // one signal per item that entered process
	gate, openGate := newGate()

	p := newPool(t, workers, workers, func(item int) int64 {
		started <- struct{}{}
		<-gate
		return int64(item)
	})
	t.Cleanup(openGate) // registered after newPool, so it runs first

	for i := 0; i < workers; i++ {
		requireSubmitted(t, submitAsync(p, i))
	}

	// All workers must start processing before the gate opens.

	for i := 0; i < workers; i++ {
		waitFor(t, started, "all workers to start an item")
	}
}

func TestSubmitBlocksWhenQueueFull(t *testing.T) {
	const queueSize = 2
	started := make(chan struct{}, queueSize+2)
	release := make(chan struct{}) // each send lets the worker finish one item
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }

	p := newPool(t, 1, queueSize, func(item int) int64 {
		started <- struct{}{}
		<-release
		return int64(item)
	})
	t.Cleanup(releaseAll) // registered after newPool, so it runs first

	// Item 0 goes to the only worker, which then blocks inside process.
	requireSubmitted(t, submitAsync(p, 0))
	waitFor(t, started, "the worker to start item 0")

	// Items 1 and 2 fill the queue.
	for i := 1; i <= queueSize; i++ {
		requireSubmitted(t, submitAsync(p, i))
	}

	// The queue is full, so Submit of item 3 must block.
	blocked := submitAsync(p, 3)
	select {
	case err := <-blocked:
		t.Fatalf("Submit on a full queue returned (error = %v), want it to block", err)
	case <-time.After(50 * time.Millisecond):

	}

	// Release the worker to free a queue slot.
	select {
	case release <- struct{}{}:
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for the worker to take the release signal")
	}
	requireSubmitted(t, blocked)

	releaseAll()
	closeAndWait(t, p)
	if _, count := p.Results(); count != 4 {
		t.Fatalf("processed %d items, want 4", count)
	}
}

// Exactly-once, producers and aggregation

func TestEachItemProcessedExactlyOnce(t *testing.T) {
	const (
		producers        = 8
		itemsPerProducer = 500
	)

	var mu sync.Mutex
	processed := make(map[int]int) // item id -> how many times it was processed

	p := newPool(t, 4, 3, func(item int) int64 {
		mu.Lock()
		processed[item]++
		mu.Unlock()
		return 1
	})

	// Producer i submits the ids i*500 .. i*500+499, so every id is unique.
	want := make(map[int]bool)
	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for i := 0; i < producers; i++ {
		for j := 0; j < itemsPerProducer; j++ {
			want[i*itemsPerProducer+j] = true
		}
		go func() {
			defer producersWG.Done()
			for j := 0; j < itemsPerProducer; j++ {
				if err := p.Submit(i*itemsPerProducer + j); err != nil {
					t.Errorf("Submit() error = %v", err)
					return
				}
			}
		}()
	}

	waitGroupWait(t, &producersWG, "the producers")
	closeAndWait(t, p)

	// Wait has returned, so all writes to processed happened before this point.
	checkExactlyOnce(t, processed, want)
}

func TestResultsAggregateAllItems(t *testing.T) {
	const (
		producers        = 4
		itemsPerProducer = 250
		totalItems       = producers * itemsPerProducer
	)

	p := newPool(t, 4, 3, func(item int) int64 { return int64(item) * 2 })

	// Producers submit distinct items covering 1 through totalItems.
	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for i := 0; i < producers; i++ {
		go func() {
			defer producersWG.Done()
			for j := 1; j <= itemsPerProducer; j++ {
				if err := p.Submit(i*itemsPerProducer + j); err != nil {
					t.Errorf("Submit() error = %v", err)
					return
				}
			}
		}()
	}

	waitGroupWait(t, &producersWG, "the producers")
	closeAndWait(t, p)

	sum, count := p.Results()
	const wantSum = totalItems * (totalItems + 1) // 2 * (1 + 2 + ... + totalItems)
	if sum != wantSum || count != totalItems {
		t.Fatalf("Results() = (%d, %d), want (%d, %d)", sum, count, wantSum, totalItems)
	}
}

func TestResultsWithNoItems(t *testing.T) {
	p := newPool(t, 2, 2, identity)
	closeAndWait(t, p)

	if sum, count := p.Results(); sum != 0 || count != 0 {
		t.Fatalf("Results() = (%d, %d), want (0, 0)", sum, count)
	}
}

func TestResultsSnapshotIsConsistent(t *testing.T) {
	const items = 2000

	// Every result is 1, so in any consistent snapshot sum equals count.
	p := newPool(t, 4, 4, func(int) int64 { return 1 })

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	var stopOnce sync.Once
	stopReader := func() {
		stopOnce.Do(func() { close(stop) })
		waitFor(t, readerDone, "the reader")
	}
	// Registered after newPool, so it runs first and the reader also stops
	// when the test fails early.
	t.Cleanup(stopReader)
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if sum, count := p.Results(); sum != count {
				t.Errorf("inconsistent snapshot: sum = %d, count = %d", sum, count)
				return
			}
		}
	}()

	for i := 0; i < items; i++ {
		requireSubmitted(t, submitAsync(p, i))
	}
	closeAndWait(t, p)
	stopReader()

	if sum, count := p.Results(); sum != items || count != items {
		t.Fatalf("Results() = (%d, %d), want (%d, %d)", sum, count, items, items)
	}
}

// Shutdown
func TestCloseDrainsQueuedItems(t *testing.T) {
	const (
		workers   = 2
		queueSize = 10
		items     = workers + queueSize
	)
	started := make(chan struct{}, items)
	gate, openGate := newGate()

	p := newPool(t, workers, queueSize, func(int) int64 {
		started <- struct{}{}
		<-gate
		return 1
	})
	t.Cleanup(openGate) // registered after newPool, so it runs first

	for i := 0; i < items; i++ {
		requireSubmitted(t, submitAsync(p, i))
	}
	for i := 0; i < workers; i++ {
		waitFor(t, started, "both workers to start an item")
	}
	// Now 2 items are inside process and 10 wait in the queue.

	// Close must return without waiting for the queued items.
	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()
	waitFor(t, closed, "Close")
	if _, count := p.Results(); count != 0 {
		t.Fatalf("processed %d items before the gate opened, want 0", count)
	}

	// After Close, every queued item must still be processed.
	openGate()
	closeAndWait(t, p)
	if _, count := p.Results(); count != items {
		t.Fatalf("processed %d items, want %d", count, items)
	}
}

func TestSubmitAfterCloseReturnsErrClosed(t *testing.T) {
	p := newPool(t, 1, 1, identity)
	closeAndWait(t, p)

	if err := p.Submit(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit() after Close() error = %v, want %v", err, ErrClosed)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	p := newPool(t, 2, 2, identity)

	// Verify repeated and concurrent Close calls are safe.
	var closers sync.WaitGroup
	for i := 0; i < 10; i++ {
		closers.Add(1)
		go func() {
			defer closers.Done()
			p.Close()
		}()
	}
	waitGroupWait(t, &closers, "concurrent Close calls")
	p.Close()
	closeAndWait(t, p)
}

func TestConcurrentSubmitAndClose(t *testing.T) {
	const (
		workers          = 4
		producers        = 8
		itemsPerProducer = 200
		queueSize        = 2
		maxItems         = producers * itemsPerProducer
	)

	var mu sync.Mutex
	processed := make(map[int]int)            // item id -> how many times it was processed
	attempts := make(chan struct{}, maxItems) // one signal before each Submit call
	gate, openGate := newGate()

	p := newPool(t, workers, queueSize, func(item int) int64 {
		mu.Lock()
		processed[item]++
		mu.Unlock()
		<-gate
		return 1
	})
	t.Cleanup(openGate) // registered after newPool, so it runs first

	// Each producer sends back the ids that Submit accepted.
	acceptedc := make(chan []int, producers)
	for i := 0; i < producers; i++ {
		go func() {
			var accepted []int
			for j := 0; j < itemsPerProducer; j++ {
				id := i*itemsPerProducer + j
				attempts <- struct{}{}
				err := p.Submit(id)
				if errors.Is(err, ErrClosed) {
					break
				}
				if err != nil {
					t.Errorf("Submit() error = %v, want nil or %v", err, ErrClosed)
					break
				}
				accepted = append(accepted, id)
			}
			acceptedc <- accepted
		}()
	}

	// At most workers+queueSize submissions can succeed while the gate is closed.
	// Wait for those submissions plus one pending attempt per producer.
	for i := 0; i < workers+queueSize+producers; i++ {
		waitFor(t, attempts, "the producers to fill the pool")
	}

	// Start Close concurrently and release the workers.
	// Exact Submit/Close overlap is not guaranteed due to scheduling.
	// Some items are accepted, the rest are rejected with ErrClosed.
	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()
	openGate()
	waitFor(t, closed, "Close")
	closeAndWait(t, p)

	want := make(map[int]bool)
	for i := 0; i < producers; i++ {
		select {
		case accepted := <-acceptedc:
			for _, id := range accepted {
				want[id] = true
			}
		case <-time.After(testTimeout):
			t.Fatal("timed out waiting for the producers")
		}
	}

	// Wait has returned, so all writes to processed happened before this point.
	checkExactlyOnce(t, processed, want)
	t.Logf("Submit accepted %d of %d items before Close", len(want), maxItems)
}
