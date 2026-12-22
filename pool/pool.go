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
	jobs      chan int // bounded queue; its capacity is the queue size
	process   ProcessFunc
	workersWG sync.WaitGroup // counts the worker goroutines that are still running

	// closeMu prevents closing the channel while sends are in progress.
	closeMu sync.RWMutex
	closed  bool

	// resultMu protects sum and count as a consistent pair.
	resultMu sync.Mutex
	sum      int64
	count    int64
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

// Submit blocks while the queue is full.
// It returns ErrClosed if the pool is closed. Safe for concurrent use.
func (p *Pool) Submit(item int) error {
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()

	if p.closed {
		return ErrClosed
	}
	p.jobs <- item
	return nil
}

// Close stops new submissions and waits for active sends.
// Queued items are still processed. Repeated calls are safe.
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

// Results returns a consistent snapshot of sum and count.
// Results are final after Wait returns.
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

func (p *Pool) addResult(result int64) {
	p.resultMu.Lock()
	defer p.resultMu.Unlock()
	p.sum += result
	p.count++
}
