package pool

import (
	"errors"
	"testing"
	"time"
)

func identity(item int) int64 { return int64(item) }

// stopWorkers closes the queue and waits until every worker has exited.
// It is a test-only helper until the pool gets its own Close and Wait.
func stopWorkers(p *Pool) {
	close(p.jobs)
	p.workersWG.Wait()
}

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
		p.jobs <- i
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
	stopWorkers(p)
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

	// More items than the queue size: the sends block until workers make room.
	for i := 0; i < items; i++ {
		p.jobs <- i
	}

	// Returns only after every worker has drained the queue and exited.
	stopWorkers(p)

	if got := len(processed); got != items {
		t.Fatalf("processed %d items, want %d", got, items)
	}
}
