package iterx_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/akriventsev/iterx"
)

func Example() {
	numbers := slices.Values([]int{1, 2, 3, 4, 5, 6})
	even := iterx.Filter(numbers, func(n int) bool { return n%2 == 0 })
	squares := iterx.Map(even, func(n int) int { return n * n })
	fmt.Println(iterx.Collect(iterx.Take(squares, 2)))
	// Output: [4 16]
}

func ExampleBatchReuse() {
	for batch := range iterx.BatchReuse(iterx.Range(1, 6, 1), 2) {
		fmt.Println(batch)
	}
	// Output:
	// [1 2]
	// [3 4]
	// [5]
}

func ExampleZip() {
	names := iterx.FromSlice([]string{"Ada", "Grace"})
	for id, name := range iterx.Zip(iterx.Range(1, 10, 1), names) {
		fmt.Println(id, name)
	}
	// Output:
	// 1 Ada
	// 2 Grace
}

func ExampleTryMap() {
	lines := iterx.Lines(strings.NewReader("12\n\n24\n"))
	nonempty := iterx.TryFilter(lines, func(line string) (bool, error) { return line != "", nil })
	values, err := iterx.CollectErr(iterx.TryMap(nonempty, strconv.Atoi))
	fmt.Println(values, err)
	// Output: [12 24] <nil>
}

func ExampleCollectErr() {
	lines := iterx.Lines(strings.NewReader("12\ninvalid\n24"))
	values, err := iterx.CollectErr(iterx.TryMap(lines, strconv.Atoi))
	fmt.Println(values == nil, errors.Is(err, strconv.ErrSyntax))
	// Output: true true
}

func ExampleMerge() {
	left := iterx.FromSlice([]string{"left"})
	right := iterx.FromSlice([]string{"right"})
	for value := range iterx.Merge(context.Background(), left, right) {
		fmt.Println(value)
	}
	// Unordered output:
	// left
	// right
}

func ExampleParallelMapOrdered() {
	squares := iterx.ParallelMapOrdered(context.Background(), iterx.Range(1, 5, 1), 2,
		func(ctx context.Context, n int) int {
			if ctx.Err() != nil {
				return 0
			}
			return n * n
		},
	)
	fmt.Println(iterx.Collect(squares))
	// Output: [1 4 9 16]
}
