package iterx

import (
	"context"
	"iter"
	"slices"
	"sync"
)

// Merge yields values from non-nil seqs as they become available, preserving
// the order within each input. It uses one feeder per input and waits for
// all feeders on completion, early break, or context cancellation. Callers
// must provide a way for blocking input iterators to terminate.
func Merge[T any](ctx context.Context, seqs ...iter.Seq[T]) iter.Seq[T] {
	return func(yield func(T) bool) {
		if ctx.Err() != nil {
			return
		}
		first := slices.IndexFunc(seqs, func(seq iter.Seq[T]) bool { return seq != nil })
		if first < 0 {
			return
		}

		ctx, cancel := context.WithCancel(ctx)
		out := make(chan T)
		var feeders sync.WaitGroup
		for _, seq := range seqs[first:] {
			if seq == nil {
				continue
			}
			feeders.Add(1)
			go func() {
				defer feeders.Done()
				if ctx.Err() != nil {
					return
				}
				for v := range seq {
					select {
					case <-ctx.Done():
						return
					case out <- v:
					}
				}
			}()
		}
		stop := closeWhenDone(cancel, out, &feeders)
		defer stop()
		for {
			select {
			case <-ctx.Done():
				return
			case v, ok := <-out:
				if !ok || ctx.Err() != nil || !yield(v) {
					return
				}
			}
		}
	}
}

// ParallelMap applies fn concurrently and yields results as they become available.
// A nil seq is empty, and a nonpositive worker count uses one worker. It panics
// immediately if fn is nil. The iterator waits for its feeder and workers on
// return. Callers must ensure fn respects its context and any blocking input
// iterator has a way to terminate.
func ParallelMap[T, U any](ctx context.Context, seq iter.Seq[T], workers int, fn func(context.Context, T) U) iter.Seq[U] {
	if fn == nil {
		panic("iterx.ParallelMap: fn must not be nil")
	}
	workers = max(1, workers)
	return func(yield func(U) bool) {
		if seq == nil || ctx.Err() != nil {
			return
		}

		results, stop := startParallelMap(ctx, seq, workers, fn, nil)
		defer stop()
		for {
			select {
			case <-ctx.Done():
				return
			case result, ok := <-results:
				if !ok || ctx.Err() != nil || !yield(result.value) {
					return
				}
			}
		}
	}
}

// ParallelMapOrdered applies fn concurrently and yields results in input
// order, with at most workers dispatched items awaiting delivery. A nil seq is
// empty, and a nonpositive worker count uses one worker. It panics immediately
// if fn is nil. The iterator waits for its feeder and workers on return.
// Callers must ensure fn respects its context and any blocking input iterator
// has a way to terminate.
func ParallelMapOrdered[T, U any](ctx context.Context, seq iter.Seq[T], workers int, fn func(context.Context, T) U) iter.Seq[U] {
	if fn == nil {
		panic("iterx.ParallelMapOrdered: fn must not be nil")
	}
	workers = max(1, workers)
	return func(yield func(U) bool) {
		if seq == nil || ctx.Err() != nil {
			return
		}

		slots := make(chan struct{}, workers)
		type ringEntry struct {
			value U
			ready bool
		}
		ring := make([]ringEntry, workers)
		results, stop := startParallelMap(ctx, seq, workers, fn, slots)
		defer stop()

		var nextIdx uint64
		for {
			select {
			case <-ctx.Done():
				return
			case result, ok := <-results:
				if !ok {
					return
				}
				// Unreleased slots keep in-flight indices within one turn of the ring.
				ring[result.idx%uint64(workers)] = ringEntry{value: result.value, ready: true}
				for entry := &ring[nextIdx%uint64(workers)]; entry.ready; entry = &ring[nextIdx%uint64(workers)] {
					if ctx.Err() != nil {
						return
					}
					more := yield(entry.value)
					<-slots
					if !more {
						return
					}
					*entry = ringEntry{}
					nextIdx++
				}
			}
		}
	}
}

type indexedValue[T any] struct {
	idx   uint64
	value T
}

func startParallelMap[T, U any](ctx context.Context, seq iter.Seq[T], workers int, fn func(context.Context, T) U, slots chan struct{}) (<-chan indexedValue[U], func()) {
	ctx, cancel := context.WithCancel(ctx)
	jobs := make(chan indexedValue[T])
	results := make(chan indexedValue[U], workers)
	var pool sync.WaitGroup
	pool.Add(1)
	go func() {
		defer pool.Done()
		defer close(jobs)
		if ctx.Err() != nil {
			return
		}

		var idx uint64
		for v := range seq {
			if slots != nil {
				select {
				case <-ctx.Done():
					return
				case slots <- struct{}{}:
				}
			}
			select {
			case <-ctx.Done():
				return
			case jobs <- indexedValue[T]{idx: idx, value: v}:
				idx++
			}
		}
	}()

	pool.Add(workers)
	for range workers {
		go func() {
			defer pool.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok || ctx.Err() != nil {
						return
					}
					result := indexedValue[U]{idx: job.idx, value: fn(ctx, job.value)}
					select {
					case <-ctx.Done():
						return
					case results <- result:
					}
				}
			}
		}()
	}
	return results, closeWhenDone(cancel, results, &pool)
}

func closeWhenDone[T any](cancel context.CancelFunc, out chan T, producers *sync.WaitGroup) func() {
	var closer sync.WaitGroup
	closer.Add(1)
	go func() {
		defer closer.Done()
		producers.Wait()
		close(out)
	}()
	return func() {
		cancel()
		closer.Wait()
	}
}
