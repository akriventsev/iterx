package iterx

import (
	"iter"
	"slices"
)

// Collect gathers values from seq in order and returns nil for an empty sequence.
func Collect[T any](seq iter.Seq[T]) []T {
	if seq == nil {
		return nil
	}
	return slices.Collect(seq)
}

// CollectCap gathers values from seq in order into a slice with the given
// initial capacity. A negative capHint is treated as zero.
func CollectCap[T any](seq iter.Seq[T], capHint int) []T {
	values := make([]T, 0, max(0, capHint))
	if seq == nil {
		return values
	}
	return slices.AppendSeq(values, seq)
}

// Reduce folds values from seq into init in iteration order and returns init
// if seq is empty. It panics if fn is nil.
func Reduce[T, Acc any](seq iter.Seq[T], init Acc, fn func(Acc, T) Acc) Acc {
	if fn == nil {
		panic("iterx.Reduce: fn must not be nil")
	}
	if seq == nil {
		return init
	}
	for v := range seq {
		init = fn(init, v)
	}
	return init
}

// Count returns the number of values yielded by seq.
func Count[T any](seq iter.Seq[T]) (n int) {
	if seq != nil {
		seq(func(T) bool {
			n++
			return true
		})
	}
	return
}

// First returns the first value from seq, or the zero value and false if empty.
func First[T any](seq iter.Seq[T]) (T, bool) {
	var zero T
	if seq == nil {
		return zero, false
	}
	for v := range seq {
		return v, true
	}
	return zero, false
}

// Any stops at the first value satisfying pred and returns false if none do.
// It panics if pred is nil.
func Any[T any](seq iter.Seq[T], pred func(T) bool) bool {
	if pred == nil {
		panic("iterx.Any: pred must not be nil")
	}
	if seq == nil {
		return false
	}
	for v := range seq {
		if pred(v) {
			return true
		}
	}
	return false
}

// All stops at the first value failing pred and returns true for an empty sequence.
// It panics if pred is nil.
func All[T any](seq iter.Seq[T], pred func(T) bool) bool {
	if pred == nil {
		panic("iterx.All: pred must not be nil")
	}
	if seq == nil {
		return true
	}
	for v := range seq {
		if !pred(v) {
			return false
		}
	}
	return true
}

// Drain consumes all values from seq and discards them.
func Drain[T any](seq iter.Seq[T]) {
	if seq == nil {
		return
	}
	for range seq {
	}
}
