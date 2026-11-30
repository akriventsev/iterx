<h1 align="center">
  <img src=".github/assets/logo.svg" alt="iterx — Lazy Pipelines for Go" width="480">
</h1>

<p align="center">
  <strong>English</strong> · <a href="README.ru.md" lang="ru">Русский</a>
</p>

<p align="center">
  <code>iterx</code> is a zero-dependency Go library for lazy pipelines over standard <code>iter.Seq</code> and <code>iter.Seq2</code>. It requires Go 1.23 or newer.
</p>

[![Go Reference](https://pkg.go.dev/badge/github.com/akriventsev/iterx.svg)](https://pkg.go.dev/github.com/akriventsev/iterx)[![CI](https://github.com/akriventsev/iterx/actions/workflows/ci.yml/badge.svg)](https://github.com/akriventsev/iterx/actions/workflows/ci.yml)[![Codecov](https://codecov.io/gh/akriventsev/iterx/branch/main/graph/badge.svg)](https://app.codecov.io/gh/akriventsev/iterx)[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Quick start

```go
package main

import (
	"fmt"
	"slices"

	"github.com/akriventsev/iterx"
)

func main() {
	numbers := slices.Values([]int{1, 2, 3, 4, 5, 6})
	even := iterx.Filter(numbers, func(n int) bool { return n%2 == 0 })
	squares := iterx.Map(even, func(n int) int { return n * n })
	fmt.Println(iterx.Collect(iterx.Take(squares, 2))) // [4 16]
}
```

- Use `Batch` to retain batches. `BatchReuse` shares a single buffer, so copy a batch if you need it beyond the current loop iteration.
- Use `Lines`, `TryMap`, `TryFilter`, and `CollectErr` for streams that stop on the first error.
- `Merge` combines concurrent inputs. `ParallelMap` yields results as they become available, and `ParallelMapOrdered` preserves input order. Callbacks must respect the context, and blocking inputs need a way to terminate.

More runnable examples are in [example_test.go](example_test.go).

## Benchmarks

The published measurements used Go 1.24.3 on macOS (`darwin/arm64`, Apple M1 Max, `GOMAXPROCS=10`). `vs Raw` divides each `ns/op` value by the raw loop time in its table.

On Go 1.23.0, `iterx` measured 15 allocs/op in `Collect` and 0 allocs/op in `Count` on the same machine.

### Collect

Each pipeline starts with 1,000,000 integers, filters for even values, doubles them, and collects the first 1,000 results. The raw loop and iterator pipelines stop after visiting 1,999 inputs. The eager `lo` slice pipeline materializes the filtered and mapped slices before taking the first 1,000 results. Setup and result validation are outside the timed section. [samber/lo v1.53.0](https://github.com/samber/lo/releases/tag/v1.53.0)

| Implementation | ns/op | vs Raw | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Raw `for` loop | 3,926 | 1.00x | 25,208 | 12 |
| `iterx` | 4,595 | **1.17x** | 25,208 | 12 |
| `samber/lo/it` (iterators) | 18,819 | 4.79x | 25,272 | 15 |
| `samber/lo` (slices) | 1,308,207 | 333.2x | 12,017,669 | 3 |

### Count

The same filter, map, and limit feed `Count` (`Length` for `samber/lo/it`). Each implementation also sums the mapped values so the mapping work contributes to the result. The raw loop and `iterx` both measured **0 B/op and 0 allocs/op**.

| Implementation | ns/op | vs Raw | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Raw `for` loop | 1,641 | 1.00x | 0 | 0 |
| `iterx` | 2,499 | **1.52x** | **0** | **0** |
| `samber/lo/it` (iterators) | 15,949 | 9.72x | 48 | 3 |

Run from the repository root to reproduce the comparison in the isolated benchmark module.

```sh
(cd benchmarks && go test -bench=. -benchmem)
```

## Development

CI runs the race tests and benchmark smoke tests on Go 1.23.0 and the latest stable release.

```sh
go vet ./...
go test -race ./...
```


Markdown

### Performance Tips

- **Preallocate when the bound is known.** `Collect` grows the slice dynamically. When collecting after `Take(n)` or a 1:1 `Map` over a known-size slice, use `CollectCap(seq, n)` to avoid growing the backing array.

```go
  // Reserve capacity for up to 1,000 results.
  top := iterx.CollectCap(iterx.Take(filtered, 1000), 1000)
```

- **Zero-alloc batching**: Use ```BatchReuse``` instead of ```Batch``` in hot loops when you process each batch immediately and don't retain the slice across iterations.
