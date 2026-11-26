package runner

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Options controls the shared bounded worker pool.
type Options struct {
	Concurrency int
	Timeout     time.Duration // Zero uses only the parent context's deadline, if any.
}

// Stream scans all items with bounded concurrency and emits results in input
// order. Only one concurrency-sized window is scheduled at a time, so a slow
// early item cannot cause an unbounded reorder buffer.
func Stream[Input, Output any](
	ctx context.Context,
	items []Input,
	opts Options,
	scan func(context.Context, Input) Output,
	emit func(Output) error,
) error {
	if opts.Concurrency < 1 {
		return fmt.Errorf("concurrency must be greater than 0")
	}
	if opts.Timeout < 0 {
		return fmt.Errorf("timeout must be at least 0")
	}
	if len(items) == 0 {
		return nil
	}

	type job struct {
		index int
		item  Input
	}
	type completed struct {
		index  int
		output Output
	}

	workers := opts.Concurrency
	if workers > len(items) {
		workers = len(items)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	jobs := make(chan job, workers)
	completedJobs := make(chan completed, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for current := range jobs {
				if runCtx.Err() != nil {
					return
				}
				var scanCtx context.Context
				var cancel context.CancelFunc
				if opts.Timeout == 0 {
					scanCtx, cancel = context.WithCancel(runCtx)
				} else {
					scanCtx, cancel = context.WithTimeout(runCtx, opts.Timeout)
				}
				output := scan(scanCtx, current.item)
				cancel()
				select {
				case completedJobs <- completed{index: current.index, output: output}:
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	nextToSchedule := 0
	jobsClosed := false
	schedule := func() {
		jobs <- job{index: nextToSchedule, item: items[nextToSchedule]}
		nextToSchedule++
		if nextToSchedule == len(items) {
			close(jobs)
			jobsClosed = true
		}
	}
	for nextToSchedule < workers {
		schedule()
	}

	nextToEmit := 0
	pending := make(map[int]Output, workers)
	for nextToEmit < len(items) {
		select {
		case current := <-completedJobs:
			pending[current.index] = current.output
			for {
				output, ready := pending[nextToEmit]
				if !ready {
					break
				}
				delete(pending, nextToEmit)
				if err := emit(output); err != nil {
					cancelRun()
					if !jobsClosed {
						close(jobs)
					}
					wg.Wait()
					return err
				}
				nextToEmit++
				if nextToSchedule < len(items) {
					schedule()
				}
			}
		case <-ctx.Done():
			cancelRun()
			if !jobsClosed {
				close(jobs)
			}
			wg.Wait()
			return ctx.Err()
		}
	}
	wg.Wait()
	return nil
}
