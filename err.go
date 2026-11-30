package iterx

import "iter"

// TryMap lazily applies fn to each successful value from seq. It yields the
// zero value of U and stops at the first error from seq or fn. It panics if fn is nil.
func TryMap[T, U any](seq iter.Seq2[T, error], fn func(T) (U, error)) iter.Seq2[U, error] {
	if fn == nil {
		panic("iterx.TryMap: fn must not be nil")
	}
	if seq == nil {
		return emptySeq2[U, error]
	}
	return func(yield func(U, error) bool) {
		for v, err := range seq {
			var out U
			if err == nil {
				out, err = fn(v)
			}
			if err != nil {
				var zero U
				out = zero
			}
			if !yield(out, err) || err != nil {
				return
			}
		}
	}
}

// TryFilter yields successful values from seq for which pred returns true.
// It yields the zero value of T and stops at the first error from seq or pred.
// It panics if pred is nil.
func TryFilter[T any](seq iter.Seq2[T, error], pred func(T) (bool, error)) iter.Seq2[T, error] {
	if pred == nil {
		panic("iterx.TryFilter: pred must not be nil")
	}
	if seq == nil {
		return emptySeq2[T, error]
	}
	return func(yield func(T, error) bool) {
		for v, err := range seq {
			if err == nil {
				var keep bool
				keep, err = pred(v)
				if err == nil && !keep {
					continue
				}
			}
			if err != nil {
				var zero T
				v = zero
			}
			if !yield(v, err) || err != nil {
				return
			}
		}
	}
}

// CollectErr gathers values from seq in order and returns nil, nil if seq is
// empty. At the first error it discards any collected values and returns nil
// and that error.
func CollectErr[T any](seq iter.Seq2[T, error]) ([]T, error) {
	if seq == nil {
		return nil, nil
	}
	var values []T
	for v, err := range seq {
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	return values, nil
}
