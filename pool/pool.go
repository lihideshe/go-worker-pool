package pool

import (
	"errors"
	"sync"
)

// ProcessFunc processes a single item and returns its result.
// It must be safe for concurrent use and must return in finite time.
type ProcessFunc func(item int) int64

// Errors returned by New for an invalid configuration.
var (
	ErrInvalidWorkers   = errors.New("pool: number of workers must be positive")
	ErrInvalidQueueSize = errors.New("pool: queue size must be positive")
	ErrNilProcess       = errors.New("pool: process function must not be nil")
)

// Pool is a bounded work queue served by a fixed number of workers.
type Pool struct {
	jobs      chan int       // bounded queue; its capacity is the queue size
	process   ProcessFunc    // called by the workers for every item
	workersWG sync.WaitGroup // counts the worker goroutines that are still running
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

// worker processes items until the jobs channel is closed and drained.
func (p *Pool) worker() {
	defer p.workersWG.Done()
	for item := range p.jobs {
		p.process(item)
	}
}
