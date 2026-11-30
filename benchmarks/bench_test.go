package benchmarks

import (
	"slices"
	"testing"

	"github.com/akriventsev/iterx"
	"github.com/samber/lo"
	"github.com/samber/lo/it"
)

const (
	inputSize = 1_000_000
	takeLimit = 1_000
)

var pipelineResult []int

func even(n int) bool  { return n%2 == 0 }
func double(n int) int { return n * 2 }

func rawLoop(input []int) []int {
	var result []int
	for _, n := range input {
		if !even(n) {
			continue
		}
		result = append(result, double(n))
		if len(result) == takeLimit {
			break
		}
	}
	return result
}

func iterxPipeline(input []int) []int {
	filtered := iterx.Filter(iterx.FromSlice(input), even)
	mapped := iterx.Map(filtered, double)
	return iterx.Collect(iterx.Take(mapped, takeLimit))
}

func loSlicePipeline(input []int) []int {
	filtered := lo.Filter(input, func(n, _ int) bool { return even(n) })
	mapped := lo.Map(filtered, func(n, _ int) int { return double(n) })
	return lo.Take(mapped, takeLimit)
}

func loIteratorPipeline(input []int) []int {
	filtered := it.Filter(slices.Values(input), even)
	mapped := it.Map(filtered, double)
	return slices.Collect(it.Take(mapped, takeLimit))
}

func BenchmarkPipeline(b *testing.B) {
	input := benchmarkInput()
	want := make([]int, takeLimit)
	for i := range want {
		want[i] = i * 4
	}

	for _, tc := range []struct {
		name string
		run  func([]int) []int
	}{
		{name: "RawLoop", run: rawLoop},
		{name: "iterx", run: iterxPipeline},
		{name: "lo_slice", run: loSlicePipeline},
		{name: "lo_iterator", run: loIteratorPipeline},
	} {
		b.Run(tc.name, func(b *testing.B) {
			if got := tc.run(input); !slices.Equal(got, want) {
				b.Fatalf("pipeline returned incorrect values (%d results, want %d)", len(got), len(want))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				pipelineResult = tc.run(input)
			}
		})
	}
}

type countResult struct {
	count int
	sum   int
}

var pipelineCountResult countResult

func rawCount(input []int) countResult {
	var result countResult
	for _, n := range input {
		if !even(n) {
			continue
		}
		result.sum += double(n)
		result.count++
		if result.count == takeLimit {
			break
		}
	}
	return result
}

func iterxCount(input []int) countResult {
	var sum int
	filtered := iterx.Filter(iterx.FromSlice(input), even)
	mapped := iterx.Map(filtered, func(n int) int {
		value := double(n)
		sum += value
		return value
	})
	count := iterx.Count(iterx.Take(mapped, takeLimit))
	return countResult{count: count, sum: sum}
}

func loIteratorCount(input []int) countResult {
	var sum int
	filtered := it.Filter(slices.Values(input), even)
	mapped := it.Map(filtered, func(n int) int {
		value := double(n)
		sum += value
		return value
	})
	count := it.Length(it.Take(mapped, takeLimit))
	return countResult{count: count, sum: sum}
}

func BenchmarkPipelineCount(b *testing.B) {
	input := benchmarkInput()
	want := countResult{count: takeLimit, sum: 2 * takeLimit * (takeLimit - 1)}
	for _, tc := range []struct {
		name string
		run  func([]int) countResult
	}{
		{name: "RawLoop", run: rawCount},
		{name: "iterx", run: iterxCount},
		{name: "lo_iterator", run: loIteratorCount},
	} {
		b.Run(tc.name, func(b *testing.B) {
			if got := tc.run(input); got != want {
				b.Fatalf("pipeline returned %+v, want %+v", got, want)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				pipelineCountResult = tc.run(input)
			}
		})
	}
}

func benchmarkInput() []int {
	input := make([]int, inputSize)
	for i := range input {
		input[i] = i
	}
	return input
}
