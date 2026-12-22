package pool

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func identity(item int) int64 { return int64(item) }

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

func TestWorkersRunConcurrently(t *testing.T) {
	const workers = 4
	started := make(chan int)      // each worker reports here when it starts an item
	release := make(chan struct{}) // closed by the test to let all workers finish

	p, err := New(workers, workers, func(item int) int64 {
		started <- item
		<-release
		return int64(item)
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < workers; i++ {
		if err := p.Submit(i); err != nil {
			t.Fatal(err)
		}
	}

	// Every worker must pick up one item and block inside process.
	// This only succeeds if all workers are running at the same time.
	// The timeout is a failure guard, not a way to synchronize.
	timeout := time.After(time.Second)
	for i := 0; i < workers; i++ {
		select {
		case <-started:
		case <-timeout:
			t.Fatalf("only %d of %d workers started", i, workers)
		}
	}

	close(release)
	p.Close()
	p.Wait()
}

func TestWorkersProcessAllItemsAndExit(t *testing.T) {
	const items = 100
	processed := make(chan int, items) // large enough that process never blocks

	p, err := New(3, 5, func(item int) int64 {
		processed <- item
		return int64(item)
	})
	if err != nil {
		t.Fatal(err)
	}

	// More items than the queue size: Submit blocks until workers make room.
	for i := 0; i < items; i++ {
		if err := p.Submit(i); err != nil {
			t.Fatal(err)
		}
	}

	p.Close()
	p.Wait() // returns only after every worker has drained the queue and exited

	if got := len(processed); got != items {
		t.Fatalf("processed %d items, want %d", got, items)
	}
}

func TestSubmitAfterCloseReturnsErrClosed(t *testing.T) {
	p, err := New(1, 1, identity)
	if err != nil {
		t.Fatal(err)
	}

	p.Close()
	if err := p.Submit(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit() after Close() error = %v, want %v", err, ErrClosed)
	}
	p.Wait()
}

func TestCloseIsIdempotent(t *testing.T) {
	p, err := New(2, 2, identity)
	if err != nil {
		t.Fatal(err)
	}

	// A second close of a channel panics; Close must guard against it.
	p.Close()
	p.Close()
	p.Wait()
}

func TestConcurrentSubmitAndClose(t *testing.T) {
	const (
		producers         = 8
		itemsPerProducer  = 200
		maxItems          = producers * itemsPerProducer
		workers, queueCap = 4, 2
	)
	processed := make(chan int, maxItems) // large enough that process never blocks
	firstDone := make(chan struct{})      // closed after the first item is processed
	var once sync.Once

	p, err := New(workers, queueCap, func(item int) int64 {
		processed <- item
		once.Do(func() { close(firstDone) })
		return int64(item)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Each producer reports how many of its items Submit accepted.
	accepted := make(chan int, producers)
	var producersWG sync.WaitGroup
	producersWG.Add(producers)
	for i := 0; i < producers; i++ {
		go func() {
			defer producersWG.Done()
			n := 0
			for j := 0; j < itemsPerProducer; j++ {
				if err := p.Submit(j); err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Errorf("Submit() error = %v, want nil or %v", err, ErrClosed)
					}
					break
				}
				n++
			}
			accepted <- n
		}()
	}

	// Close while the producers are still submitting:
	// some items are accepted, the rest are rejected with ErrClosed.
	<-firstDone
	p.Close()
	p.Wait()
	producersWG.Wait()
	close(accepted)

	total := 0
	for n := range accepted {
		total += n
	}
	if got := len(processed); got != total {
		t.Fatalf("processed %d items, but Submit accepted %d", got, total)
	}
	t.Logf("Submit accepted %d of %d items before Close", total, maxItems)
}

func TestResultsAggregateAllItems(t *testing.T) {
	const (
		producers        = 4
		itemsPerProducer = 250
		totalItems       = producers * itemsPerProducer
	)

	p, err := New(4, 3, identity)
	if err != nil {
		t.Fatal(err)
	}

	// Producer i submits the items i*250+1 .. (i+1)*250, so together
	// they submit every number from 1 to totalItems exactly once.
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

	producersWG.Wait()
	p.Close()
	p.Wait()

	sum, count := p.Results()
	const wantSum = totalItems * (totalItems + 1) / 2 // 1 + 2 + ... + totalItems
	if sum != wantSum || count != totalItems {
		t.Fatalf("Results() = (%d, %d), want (%d, %d)", sum, count, wantSum, totalItems)
	}
}

func TestResultsWithNoItems(t *testing.T) {
	p, err := New(2, 2, identity)
	if err != nil {
		t.Fatal(err)
	}
	p.Close()
	p.Wait()

	if sum, count := p.Results(); sum != 0 || count != 0 {
		t.Fatalf("Results() = (%d, %d), want (0, 0)", sum, count)
	}
}
