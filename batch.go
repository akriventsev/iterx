package iterx

import "iter"

// Batch groups values from seq into slices of at most size elements. Only the
// last batch may be shorter. Each batch owns its backing array and may be retained.
// Batch panics if size is nonpositive.
func Batch[T any](seq iter.Seq[T], size int) iter.Seq[[]T] {
	if size <= 0 {
		panic("iterx.Batch: size must be positive")
	}
	if seq == nil {
		return emptySeq[[]T]
	}
	return func(yield func([]T) bool) {
		var buf []T
		for v := range seq {
			if buf == nil {
				buf = make([]T, 0, size)
			}
			buf = append(buf, v)
			if len(buf) == size {
				if !yield(buf) {
					return
				}
				buf = nil
			}
		}
		if len(buf) > 0 && !yield(buf) {
			return
		}
	}
}

// BatchReuse groups values from seq into slices of at most size elements using
// one backing buffer per iteration. A yielded slice is valid only during the
// current loop iteration. Copy it to retain its values.
// BatchReuse panics if size is nonpositive.
func BatchReuse[T any](seq iter.Seq[T], size int) iter.Seq[[]T] {
	if size <= 0 {
		panic("iterx.BatchReuse: size must be positive")
	}
	if seq == nil {
		return emptySeq[[]T]
	}
	return func(yield func([]T) bool) {
		var buf []T
		for v := range seq {
			if buf == nil {
				buf = make([]T, 0, size)
			}
			buf = append(buf, v)
			if len(buf) == size {
				more := yield(buf)
				clear(buf)
				if !more {
					return
				}
				buf = buf[:0]
			}
		}
		if len(buf) > 0 {
			more := yield(buf)
			clear(buf[:cap(buf)])
			if !more {
				return
			}
		}
	}
}

// Zip pairs values from s1 and s2 in order until either sequence ends.
// If s2 ends first, Zip may consume one unpaired value from s1.
func Zip[T, U any](s1 iter.Seq[T], s2 iter.Seq[U]) iter.Seq2[T, U] {
	if s1 == nil || s2 == nil {
		return emptySeq2[T, U]
	}
	return func(yield func(T, U) bool) {
		next, stop := iter.Pull(s2)
		defer stop()
		for first := range s1 {
			second, ok := next()
			if !ok || !yield(first, second) {
				return
			}
		}
	}
}
