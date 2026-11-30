package iterx

import (
	"bufio"
	"context"
	"io"
	"iter"
	"slices"
)

// Integer is the set of signed and unsigned integer types supported by Range.
type Integer interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr
}

// FromSlice yields the elements of s in order without copying them.
func FromSlice[T any](s []T) iter.Seq[T] {
	return slices.Values(s)
}

// FromChan receives values until ch is closed, ctx is canceled, or iteration stops.
func FromChan[T any](ctx context.Context, ch <-chan T) iter.Seq[T] {
	return func(yield func(T) bool) {
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case v, ok := <-ch:
				if !ok || !yield(v) {
					return
				}
			}
		}
	}
}

// Range yields values from start toward end by step, excluding end.
// A zero step or a step pointing away from end yields nothing.
func Range[T Integer](start, end, step T) iter.Seq[T] {
	return func(yield func(T) bool) {
		if step > 0 {
			for v := start; v < end; {
				if !yield(v) {
					return
				}
				next := v + step
				if next <= v {
					return // Addition wrapped around.
				}
				v = next
			}
		} else if step < 0 {
			for v := start; v > end; {
				if !yield(v) {
					return
				}
				next := v + step
				if next >= v {
					return // Addition wrapped around.
				}
				v = next
			}
		}
	}
}

// Lines scans r with bufio.Scanner and yields each line without its line ending.
// A scanner error is yielded once with an empty string. Iteration consumes r.
func Lines(r io.Reader) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		scanner := bufio.NewScanner(r)
		for scanner.Scan() {
			if !yield(scanner.Text(), nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			if !yield("", err) {
				return
			}
		}
	}
}
