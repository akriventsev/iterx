<h1 align="center">
  <img src=".github/assets/logo.svg" alt="iterx — ленивые конвейеры для Go" width="480">
</h1>

<p align="center">
  <a href="README.md" lang="en">English</a> · <strong>Русский</strong>
</p>

<p align="center">
  <code>iterx</code> — библиотека Go без внешних зависимостей для ленивых конвейеров на базе стандартных <code>iter.Seq</code> и <code>iter.Seq2</code>. Требуется Go 1.23 или новее.
</p>

[![Go Reference](https://pkg.go.dev/badge/github.com/akriventsev/iterx.svg)](https://pkg.go.dev/github.com/akriventsev/iterx)[![CI](https://github.com/akriventsev/iterx/actions/workflows/ci.yml/badge.svg)](https://github.com/akriventsev/iterx/actions/workflows/ci.yml)[![Codecov](https://codecov.io/gh/akriventsev/iterx/branch/main/graph/badge.svg)](https://app.codecov.io/gh/akriventsev/iterx)[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Быстрый старт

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

- Используйте `Batch`, если пакеты нужно сохранять для дальнейшей обработки. `BatchReuse` переиспользует один буфер, поэтому копируйте пакет, если он нужен после текущей итерации.
- Используйте `Lines`, `TryMap`, `TryFilter` и `CollectErr` для обработки потоков с остановкой при первой ошибке.
- `Merge` объединяет потоки, которые читаются параллельно. `ParallelMap` выдаёт результаты по мере готовности, а `ParallelMapOrdered` сохраняет порядок входных данных. Функции обработки должны учитывать отмену контекста. Для блокирующихся входных итераторов нужен способ завершения.

Примеры использования находятся в [example_test.go](example_test.go).

## Бенчмарки

Замеры в таблицах сделаны на Go 1.24.3 под macOS (`darwin/arm64`, Apple M1 Max, `GOMAXPROCS=10`). `vs Raw` показывает отношение времени `ns/op` к времени обычного цикла в той же таблице.

На той же машине с Go 1.23.0 у `iterx` получилось 15 аллокаций на операцию для `Collect` и 0 для `Count`.

### Collect

Каждый конвейер получает 1 000 000 целых чисел, оставляет чётные, удваивает их и собирает первые 1 000 результатов. Обычный цикл и конвейеры на итераторах останавливаются после обработки 1 999 входных значений. Вариант `lo` на слайсах целиком формирует слайсы после фильтрации и преобразования, а затем берёт первые 1 000 результатов. Подготовка данных и проверка результатов выполняются вне замера. [samber/lo v1.53.0](https://github.com/samber/lo/releases/tag/v1.53.0)

| Реализация | ns/op | vs Raw | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Обычный цикл `for` | 3 926 | 1.00x | 25 208 | 12 |
| `iterx` | 4 595 | **1.17x** | 25 208 | 12 |
| `samber/lo/it` (итераторы) | 18 819 | 4.79x | 25 272 | 15 |
| `samber/lo` (слайсы) | 1 308 207 | 333.2x | 12 017 669 | 3 |

### Count

Конвейер выполняет ту же фильтрацию и преобразование, берёт первые 1 000 результатов и подсчитывает их через `Count` (`Length` у `samber/lo/it`). Каждая реализация также суммирует преобразованные значения, чтобы результат зависел от работы `Map`. Обычный цикл и `iterx` показали **0 B/op и 0 allocs/op**.

| Реализация | ns/op | vs Raw | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Обычный цикл `for` | 1 641 | 1.00x | 0 | 0 |
| `iterx` | 2 499 | **1.52x** | **0** | **0** |
| `samber/lo/it` (итераторы) | 15 949 | 9.72x | 48 | 3 |

Чтобы воспроизвести сравнение необходимо запустить команду из корня репозитория.

```sh
(cd benchmarks && go test -bench=. -benchmem)
```

## Разработка

В CI тесты с детектором гонок и проверка запуска бенчмарков выполняются на Go 1.23.0 и актуальной стабильной версии Go.

```sh
go vet ./...
go test -race ./...
```

### Советы по производительности

- **Резервируйте ёмкость, если известна верхняя граница.** `Collect` увеличивает слайс по мере заполнения. После `Take(n)` или `Map` по слайсу известной длины используйте `CollectCap(seq, n)`, чтобы избежать роста массива.

```go
// Резервируем место для 1 000 результатов.
top := iterx.CollectCap(iterx.Take(filtered, 1000), 1000)
```

- **Переиспользуйте буфер пакетов.** Применяйте `BatchReuse` в горячих циклах, если обрабатываете каждый пакет сразу и не сохраняете его после текущей итерации.
