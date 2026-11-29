package connpool

import (
	"context"
	"net"
	"testing"

	"github.com/jackc/puddle/v2"
)

// BenchmarkCompare_Sync compares single-threaded Acquire + Release throughput
// between this conn-pool and github.com/jackc/puddle/v2.
func BenchmarkCompare_Sync(b *testing.B) {
	const poolSize = 10
	ctx := context.Background()

	b.Run("ConnPool", func(b *testing.B) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return noopConn{}, nil
			},
			MaxOpen: poolSize,
			MaxIdle: poolSize,
		})
		if err != nil {
			b.Fatalf("NewPool: %v", err)
		}
		defer p.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			c, err := p.Acquire(ctx)
			if err != nil {
				b.Fatalf("Acquire: %v", err)
			}
			p.Release(c, nil)
		}
	})

	b.Run("Puddle", func(b *testing.B) {
		pool, err := puddle.NewPool(&puddle.Config[net.Conn]{
			Constructor: func(ctx context.Context) (net.Conn, error) {
				return noopConn{}, nil
			},
			Destructor: func(net.Conn) {},
			MaxSize:    int32(poolSize),
		})
		if err != nil {
			b.Fatalf("puddle.NewPool: %v", err)
		}
		defer pool.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := pool.Acquire(ctx)
			if err != nil {
				b.Fatalf("Acquire: %v", err)
			}
			res.Release()
		}
	})
}

// BenchmarkCompare_Async compares concurrent Acquire + Release throughput
// across multiple parallel goroutines between this conn-pool and github.com/jackc/puddle/v2.
func BenchmarkCompare_Async(b *testing.B) {
	const poolSize = 100
	ctx := context.Background()

	b.Run("ConnPool", func(b *testing.B) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return noopConn{}, nil
			},
			MaxOpen: poolSize,
			MaxIdle: poolSize,
		})
		if err != nil {
			b.Fatalf("NewPool: %v", err)
		}
		defer p.Close()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c, err := p.Acquire(ctx)
				if err != nil {
					b.Errorf("Acquire: %v", err)
					return
				}
				p.Release(c, nil)
			}
		})
	})

	b.Run("Puddle", func(b *testing.B) {
		pool, err := puddle.NewPool(&puddle.Config[net.Conn]{
			Constructor: func(ctx context.Context) (net.Conn, error) {
				return noopConn{}, nil
			},
			Destructor: func(net.Conn) {},
			MaxSize:    int32(poolSize),
		})
		if err != nil {
			b.Fatalf("puddle.NewPool: %v", err)
		}
		defer pool.Close()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				res, err := pool.Acquire(ctx)
				if err != nil {
					b.Errorf("Acquire: %v", err)
					return
				}
				res.Release()
			}
		})
	})
}
