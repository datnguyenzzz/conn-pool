# Connection pool

Simple yet effective & reliable connection pool

Bench against `github.com/jackc/puddle/v2`

```
goos: darwin
goarch: arm64
pkg: github.com/datnguyenzzz/conn-pool
cpu: Apple M5
BenchmarkCompare_Sync/ConnPool-10                9989264               117.8 ns/op             0 B/op          0 allocs/op
BenchmarkCompare_Sync/Puddle-10                 11394027               104.7 ns/op             0 B/op          0 allocs/op
BenchmarkCompare_Async/ConnPool-10               4709925               257.6 ns/op             0 B/op          0 allocs/op
BenchmarkCompare_Async/Puddle-10                 2486612               477.0 ns/op             0 B/op          0 allocs/op
```