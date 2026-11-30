package iterx

import (
	"context"
	"iter"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

const concurrencyTestTimeout = 3 * time.Second

var parallelMappers = []struct {
	name  string
	mapFn func(context.Context, iter.Seq[int], int, func(context.Context, int) int) iter.Seq[int]
}{
	{name: "ParallelMap", mapFn: ParallelMap[int, int]},
	{name: "ParallelMapOrdered", mapFn: ParallelMapOrdered[int, int]},
}

func TestMerge(t *testing.T) {
	seq := Merge(context.Background(), nil, FromSlice([]int{1, 3, 5}), nil, FromSlice([]int{2, 4, 6}))
	var odds, evens []int
	for v := range seq {
		if v%2 == 0 {
			evens = append(evens, v)
		} else {
			odds = append(odds, v)
		}
	}
	if !slices.Equal(odds, []int{1, 3, 5}) || !slices.Equal(evens, []int{2, 4, 6}) {
		t.Fatalf("got odds %v and evens %v, want [1 3 5] and [2 4 6] in source order", odds, evens)
	}
}

func TestParallelMapCompletionOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
	defer cancel()
	releaseFirst := make(chan struct{})
	seq := ParallelMap(ctx, Range(0, 2, 1), 2, func(ctx context.Context, v int) string {
		if v == 0 {
			select {
			case <-releaseFirst:
			case <-ctx.Done():
			}
			return "slow"
		}
		return "fast"
	})
	var got []string
	for v := range seq {
		if len(got) == 0 {
			close(releaseFirst)
		}
		got = append(got, v)
	}
	if !slices.Equal(got, []string{"fast", "slow"}) {
		t.Fatalf("got %v, want [fast slow]", got)
	}
}

func TestParallelMapOrderedSlidingWindow(t *testing.T) {
	const workers, total = 4, 30
	ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
	defer cancel()
	fastTasks := make(chan struct{}, workers-1)
	var firstDelivered, exceededWindow atomic.Bool
	seq := ParallelMapOrdered(ctx, Range(0, total, 1), workers, func(ctx context.Context, v int) int {
		switch {
		case v == 0:
			time.Sleep(5 * time.Millisecond)
			for range workers - 1 {
				select {
				case <-fastTasks:
				case <-ctx.Done():
					return v
				}
			}
		case v < workers:
			fastTasks <- struct{}{}
		case !firstDelivered.Load():
			exceededWindow.Store(true)
		}
		return v * 2
	})
	count := 0
	for v := range seq {
		if v != count*2 {
			t.Fatalf("result %d = %d, want %d", count, v, count*2)
		}
		if count == 0 {
			firstDelivered.Store(true)
		}
		count++
	}
	if count != total || exceededWindow.Load() || ctx.Err() != nil {
		t.Fatalf("got %d results, exceeded window = %t, context error = %v", count, exceededWindow.Load(), ctx.Err())
	}
}

func TestConcurrentBoundaries(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ctx := context.Background()
	checkValues(t, Merge[int](ctx))
	checkValues(t, Merge[int](ctx, nil, nil))
	checkValues(t, Merge(ctx, FromSlice([]int(nil))))

	var started atomic.Bool
	populated := func(yield func(int) bool) {
		started.Store(true)
		if !yield(1) {
			return
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	merged := Merge(canceled, populated)
	cancel()
	checkValues(t, merged)

	for _, mapper := range parallelMappers {
		t.Run(mapper.name, func(t *testing.T) {
			identity := func(_ context.Context, v int) int { return v }
			checkValues(t, mapper.mapFn(ctx, nil, 3, identity))
			checkValues(t, mapper.mapFn(ctx, FromSlice([]int(nil)), 3, identity))
			checkValues(t, mapper.mapFn(canceled, populated, 3, identity))
			for _, workers := range []int{0, -2} {
				checkValues(t, mapper.mapFn(ctx, Range(1, 5, 1), workers, identity), 1, 2, 3, 4)
			}
			t.Run("nil callback panics eagerly", func(t *testing.T) {
				defer func() {
					if got := recover(); got != "iterx."+mapper.name+": fn must not be nil" {
						t.Errorf("unexpected panic: %v", got)
					}
				}()
				mapper.mapFn(canceled, nil, 0, nil)
			})
		})
	}
	if started.Load() {
		t.Fatal("an already-canceled iterator started its source")
	}
	checkGoroutineBaseline(t, baseline)
}

func TestMergeShutdown(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cancelContext bool
	}{{name: "early break"}, {name: "context cancellation", cancelContext: true}} {
		t.Run(tc.name, func(t *testing.T) {
			const feeders = 3
			ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
			defer cancel()
			baseline := runtime.NumGoroutine()
			var started, stopped atomic.Int32
			ready := make(chan struct{})
			seqs := make([]iter.Seq[int], feeders)
			for i := range seqs {
				seqs[i] = func(yield func(int) bool) {
					defer func() {
						time.Sleep(time.Millisecond)
						stopped.Add(1)
					}()
					if started.Add(1) == feeders {
						close(ready)
					}
					select {
					case <-ready:
					case <-ctx.Done():
						return
					}
					for v := 0; yield(v); v++ {
					}
				}
			}
			count := 0
			for range Merge(ctx, seqs...) {
				count++
				if tc.cancelContext {
					cancel()
					continue
				}
				break
			}
			if count != 1 || stopped.Load() != feeders {
				t.Fatalf("got %d values and %d stopped feeders, want 1 value and %d feeders", count, stopped.Load(), feeders)
			}
			checkGoroutineBaseline(t, baseline)
		})
	}
}

func TestParallelMapShutdown(t *testing.T) {
	const workers = 3
	for _, mapper := range parallelMappers {
		t.Run(mapper.name, func(t *testing.T) {
			t.Run("early break", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
				defer cancel()
				baseline := runtime.NumGoroutine()
				var active atomic.Int32
				started := make(chan struct{}, workers-1)
				feederStopped := make(chan struct{})
				seq := mapper.mapFn(ctx, continuousInput(feederStopped), workers, func(ctx context.Context, v int) int {
					active.Add(1)
					defer active.Add(-1)
					if v == 0 {
						for range workers - 1 {
							select {
							case <-started:
							case <-ctx.Done():
								return v
							}
						}
						return v
					}
					if v < workers {
						started <- struct{}{}
					}
					<-ctx.Done()
					time.Sleep(time.Millisecond)
					return v
				})
				if v, ok := First(seq); v != 0 || !ok || ctx.Err() != nil {
					t.Fatalf("got (%d, %t) and context error %v, want (0, true) with active parent context", v, ok, ctx.Err())
				}
				checkMapShutdown(t, feederStopped, active.Load(), baseline)
			})

			t.Run("context cancellation", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), concurrencyTestTimeout)
				defer cancel()
				baseline := runtime.NumGoroutine()
				var started, active atomic.Int32
				feederStopped := make(chan struct{})
				seq := mapper.mapFn(ctx, continuousInput(feederStopped), workers, func(ctx context.Context, v int) int {
					active.Add(1)
					defer active.Add(-1)
					if started.Add(1) == workers {
						cancel()
					}
					<-ctx.Done()
					time.Sleep(time.Millisecond)
					return v
				})
				if got := Count(seq); got != 0 || ctx.Err() != context.Canceled {
					t.Fatalf("got %d results and context error %v, want 0 results and context.Canceled", got, ctx.Err())
				}
				checkMapShutdown(t, feederStopped, active.Load(), baseline)
			})
		})
	}
}

func continuousInput(stopped chan<- struct{}) iter.Seq[int] {
	return func(yield func(int) bool) {
		defer func() {
			time.Sleep(time.Millisecond)
			close(stopped)
		}()
		for v := 0; yield(v); v++ {
		}
	}
}

func checkMapShutdown(t *testing.T, feederStopped <-chan struct{}, active int32, baseline int) {
	t.Helper()
	select {
	case <-feederStopped:
	default:
		t.Error("iterator returned before its feeder exited")
	}
	if active != 0 {
		t.Errorf("iterator returned with %d active workers", active)
	}
	checkGoroutineBaseline(t, baseline)
}

func checkGoroutineBaseline(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(concurrencyTestTimeout)
	for got := runtime.NumGoroutine(); got > baseline; got = runtime.NumGoroutine() {
		if time.Now().After(deadline) {
			t.Fatalf("goroutine count = %d, want at most the baseline of %d", got, baseline)
		}
		time.Sleep(time.Millisecond)
	}
}
