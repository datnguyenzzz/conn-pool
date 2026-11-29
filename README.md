# Connection pool

Simple yet effective & reliable connection pool

Bench against `github.com/jackc/puddle/v2`

```
goos: darwin
goarch: arm64
pkg: github.com/datnguyenzzz/conn-pool
cpu: Apple M5
BenchmarkCompare_Sync/ConnPool-10               15422751                75.09 ns/op            0 B/op          0 allocs/op
BenchmarkCompare_Sync/Puddle-10                 11435781               104.1 ns/op             0 B/op          0 allocs/op
BenchmarkCompare_Async/ConnPool-10               8849250               136.7 ns/op             0 B/op          0 allocs/op
BenchmarkCompare_Async/Puddle-10                 2548965               471.2 ns/op             0 B/op          0 allocs/op
```