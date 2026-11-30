package iterx

import (
	"errors"
	"io"
	"iter"
	"slices"
	"strconv"
	"strings"
	"testing"
)

type streamResult[T any] struct {
	value T
	err   error
}

func trackedErrorStream[T any](results []streamResult[T], visits, stops *int) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for result := range tracked(results, visits, stops) {
			if !yield(result.value, result.err) {
				return
			}
		}
	}
}

func checkStreamResults[T comparable](t *testing.T, seq iter.Seq2[T, error], want ...streamResult[T]) {
	t.Helper()
	var got []streamResult[T]
	for value, err := range seq {
		got = append(got, streamResult[T]{value, err})
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestErrorCombinatorsFailFast(t *testing.T) {
	for _, origin := range []string{"upstream", "callback"} {
		t.Run(origin, func(t *testing.T) {
			failure := errors.New("first error")
			items := []streamResult[int]{
				{value: 1}, {value: 2}, {value: 3}, {value: 4, err: errors.New("later error")},
			}
			wantCalls := []int{1, 2, 3}
			if origin == "upstream" {
				items[2].err = failure
				wantCalls = wantCalls[:2]
			}

			t.Run("TryMap", func(t *testing.T) {
				visits, stops := 0, 0
				var calls []int
				seq := TryMap(trackedErrorStream(items, &visits, &stops), func(v int) (string, error) {
					calls = append(calls, v)
					if v == 3 {
						return "partial result", failure
					}
					return strconv.Itoa(v), nil
				})
				if visits != 0 || len(calls) != 0 {
					t.Fatal("TryMap started iteration before consumption")
				}
				checkStreamResults(t, seq, streamResult[string]{value: "1"}, streamResult[string]{value: "2"}, streamResult[string]{err: failure})
				if visits != 3 || stops != 1 || !slices.Equal(calls, wantCalls) {
					t.Fatalf("got %d upstream visits, %d stops and calls %v, want 3 visits, 1 stop and calls %v", visits, stops, calls, wantCalls)
				}
			})

			t.Run("TryFilter", func(t *testing.T) {
				visits, stops := 0, 0
				var calls []int
				seq := TryFilter(trackedErrorStream(items, &visits, &stops), func(v int) (bool, error) {
					calls = append(calls, v)
					if v == 3 {
						return false, failure
					}
					return v%2 != 0, nil
				})
				if visits != 0 || len(calls) != 0 {
					t.Fatal("TryFilter started iteration before consumption")
				}
				checkStreamResults(t, seq, streamResult[int]{value: 1}, streamResult[int]{err: failure})
				if visits != 3 || stops != 1 || !slices.Equal(calls, wantCalls) {
					t.Fatalf("got %d upstream visits, %d stops and calls %v, want 3 visits, 1 stop and calls %v", visits, stops, calls, wantCalls)
				}
			})
		})
	}
}

func TestErrorCombinatorsEarlyBreak(t *testing.T) {
	type intStream = iter.Seq2[int, error]
	for _, tc := range []struct {
		name string
		wrap func(intStream, *int) intStream
	}{
		{name: "TryMap", wrap: func(seq intStream, calls *int) intStream {
			return TryMap(seq, func(v int) (int, error) {
				*calls += 1
				return v, nil
			})
		}},
		{name: "TryFilter", wrap: func(seq intStream, calls *int) intStream {
			return TryFilter(seq, func(int) (bool, error) {
				*calls += 1
				return true, nil
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			visits, stops, calls := 0, 0, 0
			items := []streamResult[int]{{value: 1}, {value: 2}, {err: errors.New("late error")}}
			seq := tc.wrap(trackedErrorStream(items, &visits, &stops), &calls)
			for value, err := range seq {
				if value != 1 || err != nil {
					t.Fatalf("first result = (%d, %v), want (1, nil)", value, err)
				}
				break
			}
			if visits != 1 || stops != 1 || calls != 1 {
				t.Fatalf("got %d upstream visits, %d stops and %d calls, want 1 each", visits, stops, calls)
			}
		})
	}
}

func TestCollectErr(t *testing.T) {
	visits, stops := 0, 0
	items := []streamResult[int]{{value: 1}, {value: 2}}
	if got, err := CollectErr(trackedErrorStream(items, &visits, &stops)); !slices.Equal(got, []int{1, 2}) || err != nil {
		t.Fatalf("got (%v, %v), want ([1 2], nil)", got, err)
	}
	if got, err := CollectErr(trackedErrorStream(items[:0], &visits, &stops)); got != nil || err != nil {
		t.Fatalf("empty stream returned (%v, %v), want (nil, nil)", got, err)
	}

	failure := errors.New("collect error")
	visits, stops = 0, 0
	items = []streamResult[int]{{value: 1}, {value: 2, err: failure}, {value: 3}}
	got, err := CollectErr(trackedErrorStream(items, &visits, &stops))
	if got != nil || err != failure || visits != 2 || stops != 1 {
		t.Fatalf("got (%v, %v), %d visits and %d stops, want (nil, %v), 2 visits and 1 stop", got, err, visits, stops, failure)
	}
}

func TestNilErrorSequence(t *testing.T) {
	var seq iter.Seq2[int, error]
	checkStreamResults(t, TryMap(seq, func(int) (string, error) {
		t.Fatal("TryMap called fn for nil input")
		return "", nil
	}))
	checkStreamResults(t, TryFilter(seq, func(int) (bool, error) {
		t.Fatal("TryFilter called pred for nil input")
		return false, nil
	}))
	if got, err := CollectErr(seq); got != nil || err != nil {
		t.Fatalf("CollectErr(nil) = (%v, %v), want (nil, nil)", got, err)
	}
}

func TestErrorStreamFromLines(t *testing.T) {
	parseLines := func(r io.Reader) ([]int, error) {
		nonempty := TryFilter(Lines(r), func(line string) (bool, error) { return line != "", nil })
		return CollectErr(TryMap(nonempty, strconv.Atoi))
	}

	t.Run("success", func(t *testing.T) {
		got, err := parseLines(strings.NewReader("3\n\n-2\n7"))
		if !slices.Equal(got, []int{3, -2, 7}) || err != nil {
			t.Fatalf("got (%v, %v), want ([3 -2 7], nil)", got, err)
		}
	})
	t.Run("reader error", func(t *testing.T) {
		failure := errors.New("read failed")
		got, err := parseLines(io.MultiReader(strings.NewReader("3\n"), errorReader{failure}))
		if got != nil || err != failure {
			t.Fatalf("got (%v, %v), want (nil, %v)", got, err, failure)
		}
	})
	t.Run("parse error", func(t *testing.T) {
		got, err := parseLines(strings.NewReader("3\ninvalid\n7"))
		if got != nil || !errors.Is(err, strconv.ErrSyntax) {
			t.Fatalf("got (%v, %v), want (nil, syntax error)", got, err)
		}
	})
}
