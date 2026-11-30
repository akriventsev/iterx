package iterx

import (
	"context"
	"errors"
	"io"
	"iter"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func checkValues[T comparable](t *testing.T, seq iter.Seq[T], want ...T) {
	t.Helper()
	if seq == nil {
		t.Fatal("expected a callable iterator")
	}
	if got := Collect(seq); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func checkPanic(t *testing.T, want string, call func()) {
	t.Helper()
	defer func() {
		if got := recover(); got != want {
			t.Errorf("panic = %v, want %q", got, want)
		}
	}()
	call()
}

func tracked[T any](values []T, visits, stops *int) iter.Seq[T] {
	return func(yield func(T) bool) {
		defer func() { *stops += 1 }()
		for _, v := range values {
			*visits += 1
			if !yield(v) {
				return
			}
		}
	}
}

func TestFromSlice(t *testing.T) {
	values := []int{1, 2, 3}
	seq := FromSlice(values)
	values[0] = 4
	checkValues(t, seq, 4, 2, 3)
	checkValues(t, FromSlice([]int(nil)))
}

func TestFromChan(t *testing.T) {
	ch := make(chan int, 2)
	ch <- 1
	ch <- 2
	close(ch)
	seq := FromChan(context.Background(), ch)
	checkValues(t, seq, 1, 2)
	checkValues(t, seq)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ready := make(chan int, 1)
	ready <- 3
	checkValues(t, FromChan(ctx, ready))
	if len(ready) != 1 {
		t.Fatal("received a value after cancellation")
	}

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	running := make(chan int, 2)
	running <- 1
	running <- 2
	seen := 0
	for v := range FromChan(ctx, running) {
		seen += v
		cancel()
	}
	if seen != 1 || len(running) != 1 {
		t.Fatalf("seen = %d, remaining = %d, want 1 each", seen, len(running))
	}

	ctx, cancel = context.WithCancel(context.Background())
	go cancel()
	checkValues(t, FromChan[int](ctx, nil))
}

func TestRange(t *testing.T) {
	for _, tc := range []struct {
		name             string
		start, end, step int8
		want             []int8
	}{
		{name: "ascending", start: 0, end: 5, step: 2, want: []int8{0, 2, 4}},
		{name: "descending", start: 5, end: -1, step: -2, want: []int8{5, 3, 1}},
		{name: "exclusive end", start: 0, end: 4, step: 2, want: []int8{0, 2}},
		{name: "exclusive descending end", start: 4, end: 0, step: -2, want: []int8{4, 2}},
		{name: "zero step", start: 1, end: 4},
		{name: "equal bounds", start: 2, end: 2, step: 1},
		{name: "positive wrong direction", start: 2, end: 1, step: 1},
		{name: "negative wrong direction", start: 1, end: 2, step: -1},
		{name: "positive overflow", start: 120, end: 127, step: 10, want: []int8{120}},
		{name: "negative overflow", start: -120, end: -128, step: -10, want: []int8{-120}},
		{name: "minimum step", start: 2, end: -128, step: -128, want: []int8{2, -126}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkValues(t, Range(tc.start, tc.end, tc.step), tc.want...)
		})
	}

	type small uint8
	checkValues(t, Range[small](250, 255, 4), 250, 254)
	checkValues(t, Range[small](250, 1, 4))
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

func TestLines(t *testing.T) {
	var got []string
	for line, err := range Lines(strings.NewReader("first\r\n\nlast")) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
	}
	if want := []string{"first", "", "last"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	for line, err := range Lines(strings.NewReader("")) {
		t.Fatalf("empty reader yielded (%q, %v)", line, err)
	}

	readErr := errors.New("read failed")
	r := io.MultiReader(strings.NewReader("first\n"), errorReader{readErr})
	got = nil
	var gotErrs []error
	for line, err := range Lines(r) {
		got = append(got, line)
		gotErrs = append(gotErrs, err)
	}
	if !slices.Equal(got, []string{"first", ""}) || !slices.Equal(gotErrs, []error{nil, readErr}) {
		t.Fatalf("got lines %q and errors %v, want one line followed by %v", got, gotErrs, readErr)
	}

	for line, err := range Lines(errorReader{readErr}) {
		if line != "" || !errors.Is(err, readErr) {
			t.Fatalf("got (%q, %v), want empty line and %v", line, err, readErr)
		}
		break
	}
}

func TestCoreCombinators(t *testing.T) {
	seq := FromSlice([]int{1, 2, 3, 4})
	checkValues(t, Map(seq, strconv.Itoa), "1", "2", "3", "4")
	checkValues(t, Filter(seq, func(v int) bool { return v%2 == 0 }), 2, 4)
	checkValues(t, FilterMap(seq, func(v int) (string, bool) {
		return strconv.Itoa(v), v%2 != 0
	}), "1", "3")
	checkValues(t, FlatMap(seq, func(v int) iter.Seq[string] {
		if v == 2 {
			return nil
		}
		if v == 4 {
			return FromSlice([]string(nil))
		}
		return FromSlice([]string{strconv.Itoa(v), strconv.Itoa(-v)})
	}), "1", "-1", "3", "-3")

	for _, tc := range []struct {
		name string
		wrap func(iter.Seq[int]) iter.Seq[int]
		want []int
	}{
		{name: "take", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Take(s, 2) }, want: []int{1, 2}},
		{name: "take past end", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Take(s, 5) }, want: []int{1, 2, 3, 4}},
		{name: "skip", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Skip(s, 2) }, want: []int{3, 4}},
		{name: "skip past end", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Skip(s, 5) }},
		{name: "take while", wrap: func(s iter.Seq[int]) iter.Seq[int] {
			return TakeWhile(s, func(v int) bool { return v < 3 })
		}, want: []int{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := tc.wrap(seq)
			checkValues(t, wrapped, tc.want...)
			checkValues(t, wrapped, tc.want...)
			checkValues(t, tc.wrap(FromSlice([]int(nil))))
		})
	}
	for _, n := range []int{0, -1} {
		unused := func(func(int) bool) { t.Fatal("Take visited upstream with a nonpositive count") }
		checkValues(t, Take(unused, n))
		skipped := Skip(seq, n)
		if reflect.ValueOf(skipped).Pointer() != reflect.ValueOf(seq).Pointer() {
			t.Fatalf("Skip with count %d wrapped the input iterator", n)
		}
		checkValues(t, skipped, 1, 2, 3, 4)
	}

	var tapped []int
	for v := range Tap(seq, func(v int) { tapped = append(tapped, v) }) {
		if len(tapped) != v || tapped[v-1] != v {
			t.Fatalf("tap had seen %v when %d was yielded", tapped, v)
		}
	}
}

func TestNilSequenceCombinators(t *testing.T) {
	var seq iter.Seq[int]
	unexpected := func(int) int {
		t.Fatal("callback called for nil input")
		return 0
	}
	pred := func(v int) bool { return unexpected(v) != 0 }
	for _, tc := range []struct {
		name string
		seq  iter.Seq[int]
	}{
		{"Map", Map(seq, unexpected)},
		{"Filter", Filter(seq, pred)},
		{"FilterMap", FilterMap(seq, func(v int) (int, bool) { return unexpected(v), false })},
		{"FlatMap", FlatMap(seq, func(v int) iter.Seq[int] {
			unexpected(v)
			return nil
		})},
		{"Take", Take(seq, 1)},
		{"TakeZero", Take(seq, 0)},
		{"Skip", Skip(seq, 1)},
		{"SkipZero", Skip(seq, 0)},
		{"TakeWhile", TakeWhile(seq, pred)},
		{"Tap", Tap(seq, func(v int) { unexpected(v) })},
	} {
		t.Run(tc.name, func(t *testing.T) { checkValues(t, tc.seq) })
	}
}

func TestNilCallbacksPanicEagerly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		argument string
		call     func()
	}{
		{"Map", "fn", func() { Map[int, int](nil, nil) }},
		{"Filter", "pred", func() { Filter[int](nil, nil) }},
		{"FilterMap", "fn", func() { FilterMap[int, int](nil, nil) }},
		{"FlatMap", "fn", func() { FlatMap[int, int](nil, nil) }},
		{"TakeWhile", "pred", func() { TakeWhile[int](nil, nil) }},
		{"Tap", "fn", func() { Tap[int](nil, nil) }},
		{"Reduce", "fn", func() { Reduce[int](nil, "initial", nil) }},
		{"Any", "pred", func() { Any[int](nil, nil) }},
		{"All", "pred", func() { All[int](nil, nil) }},
		{"TryMap", "fn", func() { TryMap[int, int](nil, nil) }},
		{"TryFilter", "pred", func() { TryFilter[int](nil, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkPanic(t, "iterx."+tc.name+": "+tc.argument+" must not be nil", tc.call)
		})
	}
}

func TestCombinatorEarlyBreak(t *testing.T) {
	identity := func(v int) int { return v }
	accept := func(int) bool { return true }
	for _, tc := range []struct {
		name    string
		wrap    func(iter.Seq[int]) iter.Seq[int]
		skipped int
	}{
		{name: "Map", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Map(s, identity) }},
		{name: "Filter", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Filter(s, accept) }},
		{name: "FilterMap", wrap: func(s iter.Seq[int]) iter.Seq[int] {
			return FilterMap(s, func(v int) (int, bool) { return v, true })
		}},
		{name: "Take", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Take(s, 3) }},
		{name: "Skip", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Skip(s, 1) }, skipped: 1},
		{name: "TakeWhile", wrap: func(s iter.Seq[int]) iter.Seq[int] { return TakeWhile(s, accept) }},
		{name: "Tap", wrap: func(s iter.Seq[int]) iter.Seq[int] { return Tap(s, func(int) {}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			visits, stops := 0, 0
			seq := tc.wrap(tracked([]int{1, 2, 3}, &visits, &stops))
			if visits != 0 || stops != 0 {
				t.Fatal("wrapping the sequence started iteration")
			}
			want := tc.skipped + 1
			for v := range seq {
				if v != want {
					t.Fatalf("first value = %d, want %d", v, want)
				}
				break
			}
			if visits != want || stops != 1 {
				t.Fatalf("upstream visits = %d, stops = %d, want %d visits and 1 stop", visits, stops, want)
			}
			checkValues(t, tc.wrap(FromSlice([]int(nil))))
		})
	}

	t.Run("FlatMap", func(t *testing.T) {
		outerVisits, outerStops, innerVisits, innerStops := 0, 0, 0, 0
		seq := FlatMap(tracked([]int{1, 2}, &outerVisits, &outerStops), func(v int) iter.Seq[int] {
			return tracked([]int{v, -v}, &innerVisits, &innerStops)
		})
		for v := range seq {
			if v != 1 {
				t.Fatalf("first value = %d, want 1", v)
			}
			break
		}
		if outerVisits != 1 || outerStops != 1 || innerVisits != 1 || innerStops != 1 {
			t.Fatalf("outer visits/stops = %d/%d, inner visits/stops = %d/%d, want 1 each",
				outerVisits, outerStops, innerVisits, innerStops)
		}
		checkValues(t, seq, 1, -1, 2, -2)
		checkValues(t, FlatMap(FromSlice([]int(nil)), func(int) iter.Seq[int] {
			t.Fatal("FlatMap called fn for empty input")
			return nil
		}))
	})
}

func TestTakeAndTakeWhileStopUpstream(t *testing.T) {
	visits, stops := 0, 0
	seq := tracked([]int{1, 2, 3, 4}, &visits, &stops)
	checkValues(t, Take(seq, 2), 1, 2)
	if visits != 2 || stops != 1 {
		t.Fatalf("Take visits = %d, stops = %d, want 2 and 1", visits, stops)
	}

	visits, stops = 0, 0
	checkValues(t, TakeWhile(seq, func(v int) bool { return v < 3 }), 1, 2)
	if visits != 3 || stops != 1 {
		t.Fatalf("TakeWhile visits = %d, stops = %d, want 3 and 1", visits, stops)
	}
}

func TestSourceEarlyBreak(t *testing.T) {
	t.Run("FromSlice", func(t *testing.T) {
		for v := range FromSlice([]int{1, 2}) {
			if v != 1 {
				t.Fatalf("first value = %d, want 1", v)
			}
			break
		}
	})

	t.Run("FromChan", func(t *testing.T) {
		ch := make(chan int, 2)
		ch <- 1
		ch <- 2
		close(ch)
		seq := FromChan(context.Background(), ch)
		for v := range seq {
			if v != 1 {
				t.Fatalf("first value = %d, want 1", v)
			}
			break
		}
		checkValues(t, seq, 2)
	})

	t.Run("Range", func(t *testing.T) {
		for _, seq := range []iter.Seq[int]{Range(1, 5, 1), Range(1, -3, -1)} {
			for v := range seq {
				if v != 1 {
					t.Fatalf("first value = %d, want 1", v)
				}
				break
			}
		}
	})

	t.Run("Lines", func(t *testing.T) {
		for line, err := range Lines(strings.NewReader("first\nsecond\n")) {
			if line != "first" || err != nil {
				t.Fatalf("first output = (%q, %v), want (first, nil)", line, err)
			}
			break
		}
	})
}

func TestBatch(t *testing.T) {
	input := FromSlice([]int{1, 2, 3, 4, 5})
	got := Collect(Batch(input, 2))
	want := [][]int{{1, 2}, {3, 4}, {5}}
	if !slices.EqualFunc(got, want, slices.Equal[[]int]) {
		t.Fatalf("got %v, want %v", got, want)
	}
	got[0][0] = -1
	if got[1][0] != 3 || got[2][0] != 5 {
		t.Fatalf("mutating the first batch changed another batch: %v", got)
	}
	if got := Collect(Batch(input, 1)); len(got) != 5 {
		t.Fatalf("got %v for size 1, want five batches", got)
	}
}

func TestBatchReuse(t *testing.T) {
	values := []int{1, 2, 3, 4, 5}
	input := FromSlice([]*int{&values[0], &values[1], &values[2], &values[3], &values[4]})
	var firstSlot, secondSlot **int
	var got []int
	var sizes []int
	for batch := range BatchReuse(input, 2) {
		if firstSlot == nil {
			firstSlot, secondSlot = &batch[0], &batch[1]
		} else if firstSlot != &batch[0] {
			t.Fatal("backing buffer was replaced")
		}
		if len(batch) == 1 && *secondSlot != nil {
			t.Fatal("partial batch still retains a pointer from the previous batch")
		}
		for _, v := range batch {
			got = append(got, *v)
		}
		sizes = append(sizes, len(batch))
	}
	if !slices.Equal(got, values) || !slices.Equal(sizes, []int{2, 2, 1}) {
		t.Fatalf("got values %v and batch sizes %v", got, sizes)
	}
	if *firstSlot != nil || *secondSlot != nil {
		t.Fatal("backing buffer retained pointers after the iterator returned")
	}
}

func TestBatchEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		name string
		fn   func(iter.Seq[int], int) iter.Seq[[]int]
	}{
		{name: "Batch", fn: Batch[int]},
		{name: "BatchReuse", fn: BatchReuse[int]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Count(tc.fn(FromSlice([]int(nil)), 2)); got != 0 {
				t.Fatalf("empty upstream produced %d batches", got)
			}
			for batch := range tc.fn(nil, 2) {
				t.Fatalf("nil upstream produced batch %v", batch)
			}
			for _, size := range []int{0, -1} {
				t.Run(strconv.Itoa(size), func(t *testing.T) {
					for _, seq := range []iter.Seq[int]{nil, FromSlice([]int{1})} {
						checkPanic(t, "iterx."+tc.name+": size must be positive", func() {
							tc.fn(seq, size)
						})
					}
				})
			}

			for _, size := range []int{2, 5} {
				t.Run("break size "+strconv.Itoa(size), func(t *testing.T) {
					values := []int{1, 2, 3, 4}
					visits, stops := 0, 0
					seq := tc.fn(tracked(values, &visits, &stops), size)
					want := values[:min(size, len(values))]
					for batch := range seq {
						if !slices.Equal(batch, want) {
							t.Fatalf("got %v, want %v", batch, want)
						}
						break
					}
					if visits != len(want) || stops != 1 {
						t.Fatalf("upstream visits = %d, stops = %d, want %d and 1", visits, stops, len(want))
					}
				})
			}
		})
	}
}

func TestZip(t *testing.T) {
	for _, tc := range []struct {
		name        string
		left, right int
	}{
		{name: "left shorter", left: 2, right: 3},
		{name: "right shorter", left: 3, right: 2},
		{name: "equal lengths", left: 2, right: 2},
		{name: "empty left", right: 3},
		{name: "empty right", left: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			letters := []string{"a", "b", "c"}[:tc.right]
			seq := Zip(Range(0, tc.left, 1), FromSlice(letters))
			count := 0
			for first, second := range seq {
				if first != count || second != letters[count] {
					t.Fatalf("pair %d = (%d, %q), want (%d, %q)", count, first, second, count, letters[count])
				}
				count++
			}
			if want := min(tc.left, tc.right); count != want {
				t.Fatalf("got %d pairs, want %d", count, want)
			}
		})
	}

	t.Run("nil inputs", func(t *testing.T) {
		unused := func(func(int) bool) { t.Fatal("Zip visited the other input") }
		for _, seq := range []iter.Seq2[int, int]{Zip[int](nil, unused), Zip[int, int](unused, nil), Zip[int, int](nil, nil)} {
			for first, second := range seq {
				t.Fatalf("nil input produced pair (%d, %d)", first, second)
			}
		}
	})

	t.Run("early break", func(t *testing.T) {
		leftVisits, leftStops, rightVisits, rightStops := 0, 0, 0, 0
		left := tracked([]int{1, 2}, &leftVisits, &leftStops)
		right := tracked([]string{"a", "b"}, &rightVisits, &rightStops)
		for first, second := range Zip(left, right) {
			if first != 1 || second != "a" {
				t.Fatalf("first pair = (%d, %q), want (1, a)", first, second)
			}
			break
		}
		if leftVisits != 1 || leftStops != 1 || rightVisits != 1 || rightStops != 1 {
			t.Fatalf("left visits/stops = %d/%d, right visits/stops = %d/%d, want 1 each",
				leftVisits, leftStops, rightVisits, rightStops)
		}
	})
}

func TestSinks(t *testing.T) {
	seq := FromSlice([]int{1, 2, 3})
	empty := FromSlice([]int(nil))
	checkValues(t, seq, 1, 2, 3)
	if got := Collect(empty); got != nil {
		t.Fatalf("Collect(empty) = %v, want nil", got)
	}
	if got := CollectCap(seq, 5); !slices.Equal(got, []int{1, 2, 3}) || cap(got) != 5 {
		t.Fatalf("CollectCap = %v with capacity %d, want [1 2 3] with capacity 5", got, cap(got))
	}
	if got := CollectCap(seq, 0); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("CollectCap with no capacity hint = %v, want [1 2 3]", got)
	}
	if got, want := CollectCap(seq, -1), CollectCap(seq, 0); !slices.Equal(got, want) || cap(got) != cap(want) {
		t.Fatalf("CollectCap with negative hint = %v (cap %d), want %v (cap %d)", got, cap(got), want, cap(want))
	}
	if got := CollectCap(empty, 5); len(got) != 0 || cap(got) != 5 {
		t.Fatalf("CollectCap(empty) = %v with capacity %d, want empty with capacity 5", got, cap(got))
	}

	join := func(acc string, v int) string { return acc + strconv.Itoa(v) }
	if got := Reduce(seq, ":", join); got != ":123" {
		t.Fatalf("Reduce = %q, want :123", got)
	}
	if got := Reduce(empty, "initial", join); got != "initial" {
		t.Fatalf("Reduce(empty) = %q, want initial", got)
	}
	if got, gotEmpty := Count(seq), Count(empty); got != 3 || gotEmpty != 0 {
		t.Fatalf("Count = %d and Count(empty) = %d, want 3 and 0", got, gotEmpty)
	}

	if got, ok := First(empty); got != 0 || ok {
		t.Fatalf("First(empty) = (%d, %t), want (0, false)", got, ok)
	}
	pred := func(v int) bool { return v > 0 }
	if Any(empty, pred) || !All(empty, pred) || !All(seq, pred) || Any(seq, func(v int) bool { return v < 0 }) {
		t.Fatal("unexpected Any or All result")
	}

	visits, stops := 0, 0
	Drain(tracked([]int{1, 2, 3}, &visits, &stops))
	Drain(empty)
	if visits != 3 || stops != 1 {
		t.Fatalf("Drain visits = %d, stops = %d, want 3 and 1", visits, stops)
	}
}

func TestNilSequenceSinks(t *testing.T) {
	var seq iter.Seq[int]
	if got := Collect(seq); got != nil {
		t.Errorf("Collect(nil) = %v, want nil", got)
	}
	for _, hint := range []int{-1, 0, 5} {
		if got := CollectCap(seq, hint); got == nil || len(got) != 0 || cap(got) != max(0, hint) {
			t.Errorf("CollectCap(nil, %d) = %#v with capacity %d, want a non-nil empty slice with capacity %d", hint, got, cap(got), max(0, hint))
		}
	}
	if got := Reduce(seq, "initial", func(string, int) string {
		t.Fatal("Reduce called fn for nil input")
		return ""
	}); got != "initial" {
		t.Errorf("Reduce(nil) = %q, want initial", got)
	}
	if got := Count(seq); got != 0 {
		t.Errorf("Count(nil) = %d, want 0", got)
	}
	if got, ok := First(seq); got != 0 || ok {
		t.Errorf("First(nil) = (%d, %t), want (0, false)", got, ok)
	}
	pred := func(int) bool {
		t.Fatal("predicate called for nil input")
		return false
	}
	if Any(seq, pred) || !All(seq, pred) {
		t.Error("Any(nil) should be false and All(nil) should be true")
	}
	Drain(seq)
}

func TestSinkEarlyExit(t *testing.T) {
	t.Run("First", func(t *testing.T) {
		visits, stops := 0, 0
		got, ok := First(tracked([]int{1, 2, 3}, &visits, &stops))
		if got != 1 || !ok || visits != 1 || stops != 1 {
			t.Fatalf("result = (%d, %t), visits = %d, stops = %d, want (1, true), 1 visit and 1 stop", got, ok, visits, stops)
		}
	})

	t.Run("Any", func(t *testing.T) {
		visits, stops := 0, 0
		got := Any(tracked([]int{1, 2, 3}, &visits, &stops), func(v int) bool { return v == 2 })
		if !got || visits != 2 || stops != 1 {
			t.Fatalf("result = %t, visits = %d, stops = %d, want true, 2 visits and 1 stop", got, visits, stops)
		}
	})

	t.Run("All", func(t *testing.T) {
		visits, stops := 0, 0
		got := All(tracked([]int{1, 2, 3}, &visits, &stops), func(v int) bool { return v < 2 })
		if got || visits != 2 || stops != 1 {
			t.Fatalf("result = %t, visits = %d, stops = %d, want false, 2 visits and 1 stop", got, visits, stops)
		}
	})
}

var allocSum int

func TestAllocations(t *testing.T) {
	const count = 10_000
	input := make([]int, count)
	for i := range input {
		input[i] = i
	}
	increment := func(v int) int { return v + 1 }
	even := func(v int) bool { return v%2 == 0 }
	add := func(v int) bool {
		allocSum += v
		return true
	}

	for _, tc := range []struct {
		name string
		run  func()
		want float64
	}{
		{name: "Map", run: func() { Map(FromSlice(input), increment)(add) }},
		{name: "Filter", run: func() { Filter(FromSlice(input), even)(add) }},
		{name: "FilterMap", run: func() {
			FilterMap(FromSlice(input), func(v int) (int, bool) { return v + 1, even(v) })(add)
		}},
		{name: "Take", run: func() { Take(FromSlice(input), count/2)(add) }},
		{name: "Skip", run: func() { Skip(FromSlice(input), count/2)(add) }},
		{name: "TakeWhile", run: func() {
			TakeWhile(FromSlice(input), func(v int) bool { return v < count/2 })(add)
		}},
		{name: "Tap", run: func() { Tap(FromSlice(input), func(v int) { allocSum += v })(add) }},
		{name: "Filter-Map-Take", run: func() {
			Take(Map(Filter(FromSlice(input), even), increment), 1_000)(add)
		}},
		{name: "Filter-Map-Take-Count", run: func() {
			allocSum += Count(Take(Map(Filter(FromSlice(input), even), increment), 1_000))
		}},
		{name: "BatchReuse", want: 1, run: func() {
			BatchReuse(FromSlice(input), 64)(func(batch []int) bool {
				allocSum += len(batch)
				return true
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := testing.AllocsPerRun(20, tc.run); got != tc.want {
				t.Fatalf("got %g allocs/op, want %g", got, tc.want)
			}
		})
	}
}
