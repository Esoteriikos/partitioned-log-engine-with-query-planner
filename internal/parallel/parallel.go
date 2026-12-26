// Package parallel runs a fixed number of jobs a few at a time.
package parallel

import (
	"sync"
	"sync/atomic"
)

// Each calls fn(0) to fn(n-1) from at most workers goroutines and returns the
// first error. No new job starts after an error; running ones finish.
func Each(n, workers int, fn func(i int) error) error {
	var (
		next atomic.Int64
		once sync.Once
		stop atomic.Bool
		err  error
		wg   sync.WaitGroup
	)
	for range min(n, workers) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if e := fn(i); e != nil {
					once.Do(func() { err = e })
					stop.Store(true)
				}
			}
		}()
	}
	wg.Wait()
	return err
}
