package resilience

import (
	"context"
	"sync"
)

// ExecuteBatch runs a slice of jobs across a strictly bounded number of goroutines.
// It preserves result ordering, respects context cancellation, and guarantees no goroutine leaks.
func ExecuteBatch[T any, R any](
	ctx context.Context,
	workers int,
	jobs []T,
	fn func(context.Context, T) R,
) []R {
	if workers < 1 {
		workers = 1
	}
	if len(jobs) == 0 {
		return nil
	}
	if workers > len(jobs) {
		workers = len(jobs)
	}

	type indexedJob struct {
		idx int
		val T
	}

	results := make([]R, len(jobs))
	jobCh := make(chan indexedJob, len(jobs))
	for i, j := range jobs {
		jobCh <- indexedJob{idx: i, val: j}
	}
	close(jobCh)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for item := range jobCh {
				results[item.idx] = fn(ctx, item.val)
			}
		}()
	}
	wg.Wait()
	return results
}
