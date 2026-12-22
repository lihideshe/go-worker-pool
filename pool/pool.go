package pool

import (
	"errors"
	"sync"
)

// ProcessFunc processes a single item and returns its result.
// It must be safe for concurrent use and must return in finite time.
// It must not call Submit, Close or Wait on the pool that runs it.
type ProcessFunc func(item int) int64

// Errors returned by New for an invalid configuration.
var (
	ErrInvalidWorkers   = errors.New("pool: number of workers must be positive")
	ErrInvalidQueueSize = errors.New("pool: queue size must be positive")
	ErrNilProcess       = errors.New("pool: process function must not be nil")
)

// ErrClosed is returned by Submit when the pool has already been closed.
var ErrClosed = errors.New("pool: submit on closed pool")

// Pool is a bounded work queue served by a fixed number of workers.
type Pool struct {
	jobs      chan int       // bounded queue; its capacity is the queue size
	process   ProcessFunc    // called by the workers for every item
	workersWG sync.WaitGroup // counts the worker goroutines that are still running

	// closeMu guards closed and the closing of jobs.
	// Submit holds the read lock while it sends, so many producers can send
	// at the same time. Close holds the write lock, so jobs is never closed
	// while a send is in progress.
	closeMu sync.RWMutex
	closed  bool

	// resultMu guards sum and count, so that both are always updated together.
	resultMu sync.Mutex
	sum      int64 // sum of the results of all processed items
	count    int64 // number of processed items
}

// New creates a pool with the given number of workers and queue size,
// and starts the workers immediately.
func New(workers, queueSize int, process ProcessFunc) (*Pool, error) {
	if workers <= 0 {
		return nil, ErrInvalidWorkers
	}
	if queueSize <= 0 {
		return nil, ErrInvalidQueueSize
	}
	if process == nil {
		return nil, ErrNilProcess
	}

	p := &Pool{
		jobs:    make(chan int, queueSize),
		process: process,
	}

	p.workersWG.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p, nil
}

// Submit adds item to the queue. It blocks while the queue is full.
// It returns ErrClosed if Close has already been called; in that case
// the item is not queued. Submit is safe for concurrent use.
func (p *Pool) Submit(item int) error {
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()

	if p.closed {
		return ErrClosed
	}
	p.jobs <- item
	return nil
}

// Close signals that no more items will be submitted.
// Submit calls that are already in progress, including ones blocked on a
// full queue, finish queuing their items before Close returns; later calls
// return ErrClosed. Items already queued are still processed.
// Calling Close more than once is safe; extra calls do nothing.
func (p *Pool) Close() {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()

	if p.closed {
		return
	}
	p.closed = true
	close(p.jobs)
}

// Wait blocks until every queued item has been processed and all workers
// have exited. Close must be called first, otherwise Wait never returns.
func (p *Pool) Wait() {
	p.workersWG.Wait()
}

// Results returns the sum of all results and the number of processed items.
// After Wait returns, the values are final. Called earlier, it returns a
// consistent snapshot of the items processed so far.
func (p *Pool) Results() (sum, count int64) {
	p.resultMu.Lock()
	defer p.resultMu.Unlock()
	return p.sum, p.count
}

// worker processes items until the jobs channel is closed and drained.
func (p *Pool) worker() {
	defer p.workersWG.Done()
	for item := range p.jobs {
		result := p.process(item) // runs outside the lock, so workers process in parallel
		p.addResult(result)
	}
}

// addResult adds one item's result to the aggregate.
func (p *Pool) addResult(result int64) {
	p.resultMu.Lock()
	defer p.resultMu.Unlock()
	p.sum += result
	p.count++
}
