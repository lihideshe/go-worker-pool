// Command demo demonstrates a worker pool with concurrent producers.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/lihideshe/go-worker-pool/pool"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	workers := flag.Int("workers", 4, "number of worker goroutines")
	queueSize := flag.Int("queue", 10, "capacity of the work queue")
	producers := flag.Int("producers", 3, "number of concurrent producers")
	items := flag.Int("items", 1000, "total number of items to submit")
	delay := flag.Duration("delay", time.Millisecond, "simulated work per item")
	flag.Parse()

	if *producers <= 0 {
		return errors.New("producers must be positive")
	}
	if *items < 0 {
		return errors.New("items must not be negative")
	}
	if *delay < 0 {
		return errors.New("delay must not be negative")
	}

	// Simulate work before returning the result.
	work := *delay
	process := func(item int) int64 {
		time.Sleep(work)
		return int64(item) * 2
	}

	start := time.Now()

	p, err := pool.New(*workers, *queueSize, process)
	if err != nil {
		return fmt.Errorf("create pool: %w", err)
	}

	// Producers submit distinct items, covering 1 through items exactly once.
	// A full queue blocks Submit, providing backpressure.
	errc := make(chan error, *producers)
	var producersWG sync.WaitGroup
	producersWG.Add(*producers)
	for i := 0; i < *producers; i++ {
		go func() {
			defer producersWG.Done()
			for item := i + 1; item <= *items; item += *producers {
				if err := p.Submit(item); err != nil {
					errc <- fmt.Errorf("producer %d: submit item %d: %w", i, item, err)
					return
				}
			}
		}()
	}

	// All producers are done, so no Submit can race with Close.
	producersWG.Wait()
	close(errc)

	p.Close()
	p.Wait()
	sum, count := p.Results()
	elapsed := time.Since(start)

	var submitErrs []error
	for err := range errc {
		submitErrs = append(submitErrs, err)
	}
	if len(submitErrs) > 0 {
		return errors.Join(submitErrs...)
	}

	// 2*1 + 2*2 + ... + 2*n = n*(n+1)
	n := int64(*items)
	wantCount := n
	wantSum := n * (n + 1)

	fmt.Printf("Workers:    %d\n", *workers)
	fmt.Printf("Queue size: %d\n", *queueSize)
	fmt.Printf("Producers:  %d\n", *producers)
	fmt.Printf("Processed:  %d (expected %d)\n", count, wantCount)
	fmt.Printf("Sum:        %d (expected %d)\n", sum, wantSum)
	fmt.Printf("Elapsed:    %v\n", elapsed.Round(time.Millisecond))

	if count != wantCount || sum != wantSum {
		return errors.New("results do not match the expected values")
	}
	fmt.Println("Result:     OK")
	return nil
}
