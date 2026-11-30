// Package iterx provides lazy combinators for standard Go iterators.
// A nil input sequence is treated as empty. A nil callback panics on entry.
package iterx

import "iter"

func emptySeq[T any](func(T) bool) {}

func emptySeq2[T, U any](func(T, U) bool) {}

// Map lazily applies fn to each value from seq. It panics if fn is nil.
func Map[T, U any](seq iter.Seq[T], fn func(T) U) iter.Seq[U] {
	if fn == nil {
		panic("iterx.Map: fn must not be nil")
	}
	return func(yield func(U) bool) {
		if seq == nil {
			return
		}
		seq(func(v T) bool { return yield(fn(v)) })
	}
}

// Filter yields the values from seq for which pred returns true.
// It panics if pred is nil.
func Filter[T any](seq iter.Seq[T], pred func(T) bool) iter.Seq[T] {
	if pred == nil {
		panic("iterx.Filter: pred must not be nil")
	}
	return func(yield func(T) bool) {
		if seq == nil {
			return
		}
		seq(func(v T) bool { return !pred(v) || yield(v) })
	}
}

// FilterMap applies fn to each value from seq and yields results marked true.
// It panics if fn is nil.
func FilterMap[T, U any](seq iter.Seq[T], fn func(T) (U, bool)) iter.Seq[U] {
	if fn == nil {
		panic("iterx.FilterMap: fn must not be nil")
	}
	return func(yield func(U) bool) {
		if seq == nil {
			return
		}
		seq(func(v T) bool {
			out, ok := fn(v)
			return !ok || yield(out)
		})
	}
}

// FlatMap applies fn to each value from seq and yields each resulting sequence in order.
// A nil sequence returned by fn is empty. FlatMap panics if fn is nil.
func FlatMap[T, U any](seq iter.Seq[T], fn func(T) iter.Seq[U]) iter.Seq[U] {
	if fn == nil {
		panic("iterx.FlatMap: fn must not be nil")
	}
	return func(yield func(U) bool) {
		if seq == nil {
			return
		}
		more := true
		yieldInner := func(out U) bool {
			more = yield(out)
			return more
		}
		seq(func(v T) bool {
			if inner := fn(v); inner != nil {
				inner(yieldInner)
			}
			return more
		})
	}
}

// Take yields at most n values from seq. If n is nonpositive, it leaves seq untouched.
func Take[T any](seq iter.Seq[T], n int) iter.Seq[T] {
	return func(yield func(T) bool) {
		if n <= 0 || seq == nil {
			return
		}
		remaining := n
		seq(func(v T) bool {
			remaining--
			return yield(v) && remaining > 0
		})
	}
}

// Skip discards the first n values from seq. A nil seq yields nothing.
// If n is nonpositive and seq is non-nil, Skip returns seq unchanged.
func Skip[T any](seq iter.Seq[T], n int) iter.Seq[T] {
	if seq == nil {
		return emptySeq[T]
	}
	if n <= 0 {
		return seq
	}
	return func(yield func(T) bool) {
		remaining := n
		seq(func(v T) bool {
			if remaining > 0 {
				remaining--
				return true
			}
			return yield(v)
		})
	}
}

// TakeWhile yields values from seq until the first value for which pred returns false.
// It panics if pred is nil.
func TakeWhile[T any](seq iter.Seq[T], pred func(T) bool) iter.Seq[T] {
	if pred == nil {
		panic("iterx.TakeWhile: pred must not be nil")
	}
	return func(yield func(T) bool) {
		if seq == nil {
			return
		}
		seq(func(v T) bool { return pred(v) && yield(v) })
	}
}

// Tap calls fn for each value from seq immediately before yielding that value.
// It panics if fn is nil.
func Tap[T any](seq iter.Seq[T], fn func(T)) iter.Seq[T] {
	if fn == nil {
		panic("iterx.Tap: fn must not be nil")
	}
	return func(yield func(T) bool) {
		if seq == nil {
			return
		}
		seq(func(v T) bool {
			fn(v)
			return yield(v)
		})
	}
}
