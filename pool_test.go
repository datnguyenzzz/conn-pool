package connpool

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// trackConn wraps net.Conn to observe Close calls and simulate close errors.
type trackConn struct {
	net.Conn
	mu         sync.Mutex
	closeCount int
	closeErr   error
}

func newTrackConn() *trackConn {
	c1, _ := net.Pipe()
	return &trackConn{Conn: c1}
}

func (tc *trackConn) Close() error {
	tc.mu.Lock()
	tc.closeCount++
	err := tc.closeErr
	tc.mu.Unlock()
	if tc.Conn != nil {
		_ = tc.Conn.Close()
	}
	return err
}

func (tc *trackConn) isClosed() bool {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.closeCount > 0
}

func (tc *trackConn) getCloseCount() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.closeCount
}

// --- NewPool Tests ---

func TestNewPool(t *testing.T) {
	t.Run("MissingDial", func(t *testing.T) {
		p, err := NewPool(Config{
			MaxOpen: 5,
		})
		if err == nil {
			t.Fatal("expected error when Dial is nil, got nil")
		}
		if p != nil {
			t.Fatalf("expected nil pool, got %v", p)
		}
	})

	t.Run("InvalidMaxOpen", func(t *testing.T) {
		cases := []int{0, -1, -100}
		for _, mo := range cases {
			p, err := NewPool(Config{
				Dial: func(ctx context.Context) (net.Conn, error) {
					return newTrackConn(), nil
				},
				MaxOpen: mo,
			})
			if err == nil {
				t.Fatalf("expected error for MaxOpen=%d, got nil", mo)
			}
			if p != nil {
				t.Fatalf("expected nil pool for MaxOpen=%d, got %v", mo, p)
			}
		}
	})

	t.Run("NormalizesMaxIdle", func(t *testing.T) {
		dial := func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		}

		// When MaxIdle <= 0, defaults to MaxOpen
		p1, err := NewPool(Config{Dial: dial, MaxOpen: 10, MaxIdle: 0})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if p1.max_idle != 10 {
			t.Fatalf("expected max_idle=10, got %d", p1.max_idle)
		}

		// When MaxIdle > MaxOpen, caps at MaxOpen
		p2, err := NewPool(Config{Dial: dial, MaxOpen: 5, MaxIdle: 15})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if p2.max_idle != 5 {
			t.Fatalf("expected max_idle=5, got %d", p2.max_idle)
		}

		// When 0 < MaxIdle <= MaxOpen, keeps specified value
		p3, err := NewPool(Config{Dial: dial, MaxOpen: 10, MaxIdle: 4})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if p3.max_idle != 4 {
			t.Fatalf("expected max_idle=4, got %d", p3.max_idle)
		}
	})

	t.Run("InitialState", func(t *testing.T) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return newTrackConn(), nil
			},
			MaxOpen:     5,
			MaxIdle:     3,
			MaxLifetime: 10 * time.Minute,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		p.mu.Lock()
		defer p.mu.Unlock()

		if p.open != 0 {
			t.Fatalf("expected open=0, got %d", p.open)
		}
		if len(p.idle) != 0 {
			t.Fatalf("expected len(idle)=0, got %d", len(p.idle))
		}
		if cap(p.idle) != 3 {
			t.Fatalf("expected cap(idle)=3, got %d", cap(p.idle))
		}
		if len(p.sem) != 0 || cap(p.sem) != 5 {
			t.Fatalf("expected sem len=0 cap=5, got len=%d cap=%d", len(p.sem), cap(p.sem))
		}
		if p.closed {
			t.Fatal("expected closed=false, got true")
		}
		if p.max_lifetime != 10*time.Minute {
			t.Fatalf("expected max_lifetime=10m, got %v", p.max_lifetime)
		}
	})
}

// --- Acquire Tests ---

func TestAcquire_Basics(t *testing.T) {
	dialCount := 0
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			dialCount++
			return newTrackConn(), nil
		},
		MaxOpen: 2,
		MaxIdle: 2,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	before := time.Now()
	c1, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire c1 failed: %v", err)
	}
	after := time.Now()

	if c1 == nil {
		t.Fatal("expected non-nil conn")
	}
	if dialCount != 1 {
		t.Fatalf("expected dialCount=1, got %d", dialCount)
	}

	// Verify Conn state
	if c1.closed {
		t.Fatal("expected c1.closed=false")
	}
	if c1.released {
		t.Fatal("expected c1.released=false")
	}
	if c1.created_at.Before(before) || c1.created_at.After(after) {
		t.Fatalf("created_at %v out of range [%v, %v]", c1.created_at, before, after)
	}
	if c1.last_used_at.Before(before) || c1.last_used_at.After(after) {
		t.Fatalf("last_used_at %v out of range [%v, %v]", c1.last_used_at, before, after)
	}

	// Verify Pool state
	p.mu.Lock()
	if p.open != 1 {
		t.Fatalf("expected p.open=1, got %d", p.open)
	}
	if len(p.idle) != 0 {
		t.Fatalf("expected len(p.idle)=0, got %d", len(p.idle))
	}
	if len(p.sem) != 1 {
		t.Fatalf("expected len(p.sem)=1, got %d", len(p.sem))
	}
	p.mu.Unlock()

	p.Release(c1, nil)
}

func TestAcquire_ContextCancellation(t *testing.T) {
	t.Run("PreCanceledContext", func(t *testing.T) {
		dialed := false
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				dialed = true
				return newTrackConn(), nil
			},
			MaxOpen: 1,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		c, err := p.Acquire(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if c != nil {
			t.Fatalf("expected nil conn, got %v", c)
		}
		if dialed {
			t.Fatal("expected no dial on canceled ctx")
		}

		// State check: no leak of token or open count
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.open != 0 {
			t.Fatalf("expected open=0, got %d", p.open)
		}
		if len(p.sem) != 0 {
			t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
		}
	})

	t.Run("TimeoutWaitingForSlot", func(t *testing.T) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return newTrackConn(), nil
			},
			MaxOpen: 1,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		c1, err := p.Acquire(context.Background())
		if err != nil {
			t.Fatalf("acquire c1 failed: %v", err)
		}

		// Pool is full (MaxOpen=1), Acquire with short timeout should fail
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		c2, err := p.Acquire(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
		if c2 != nil {
			t.Fatalf("expected nil conn, got %v", c2)
		}

		// Semaphore token remains exactly 1 for c1, open count is 1
		p.mu.Lock()
		if p.open != 1 {
			t.Fatalf("expected open=1, got %d", p.open)
		}
		if len(p.sem) != 1 {
			t.Fatalf("expected len(sem)=1, got %d", len(p.sem))
		}
		p.mu.Unlock()

		p.Release(c1, nil)
	})
}

func TestAcquire_DialError(t *testing.T) {
	dialErr := errors.New("dial failure")
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return nil, dialErr
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, err := p.Acquire(context.Background())
	if !errors.Is(err, dialErr) {
		t.Fatalf("expected dialErr, got %v", err)
	}
	if c != nil {
		t.Fatalf("expected nil conn, got %v", c)
	}

	// Verify state after dial error: open count decremented, sem token freed
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 0 {
		t.Fatalf("expected open=0, got %d", p.open)
	}
	if len(p.sem) != 0 {
		t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
	}
}

func TestAcquire_PoolClosed(t *testing.T) {
	t.Run("ClosedBeforeAcquire", func(t *testing.T) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return newTrackConn(), nil
			},
			MaxOpen: 1,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		_ = p.Close()

		c, err := p.Acquire(context.Background())
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("expected ErrPoolClosed, got %v", err)
		}
		if c != nil {
			t.Fatalf("expected nil conn, got %v", c)
		}

		p.mu.Lock()
		defer p.mu.Unlock()
		if p.open != 0 {
			t.Fatalf("expected open=0, got %d", p.open)
		}
		if len(p.sem) != 0 {
			t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
		}
	})

	t.Run("ClosedDuringDial", func(t *testing.T) {
		dialStarted := make(chan struct{})
		dialProceed := make(chan struct{})
		tc := newTrackConn()

		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				close(dialStarted)
				<-dialProceed
				return tc, nil
			},
			MaxOpen: 1,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		acquireDone := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(context.Background())
			acquireDone <- acqErr
		}()

		<-dialStarted
		// Close pool while dial is in-flight
		_ = p.Close()
		close(dialProceed)

		err = <-acquireDone
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("expected ErrPoolClosed, got %v", err)
		}

		// The raw conn should have been closed when Acquire noticed pool was closed
		if !tc.isClosed() {
			t.Fatal("expected dialed conn to be closed when pool was closed during dial")
		}

		p.mu.Lock()
		defer p.mu.Unlock()
		if p.open != 0 {
			t.Fatalf("expected open=0, got %d", p.open)
		}
		if len(p.sem) != 0 {
			t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
		}
	})
}

func TestAcquire_ReuseIdleLIFO(t *testing.T) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		},
		MaxOpen: 3,
		MaxIdle: 3,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c1, _ := p.Acquire(context.Background())
	c2, _ := p.Acquire(context.Background())

	// Release c1 first, then c2. Idle stack is [c1, c2]
	p.Release(c1, nil)
	p.Release(c2, nil)

	p.mu.Lock()
	if len(p.idle) != 2 {
		t.Fatalf("expected len(idle)=2, got %d", len(p.idle))
	}
	p.mu.Unlock()

	// Acquire should pop LIFO -> c2 first
	firstPopped, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	if firstPopped != c2 {
		t.Fatalf("expected LIFO reuse of c2, got %v", firstPopped)
	}
	if firstPopped.released {
		t.Fatal("expected firstPopped.released=false after acquire")
	}

	// Next Acquire should pop c1
	secondPopped, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	if secondPopped != c1 {
		t.Fatalf("expected LIFO reuse of c1, got %v", secondPopped)
	}

	p.Release(firstPopped, nil)
	p.Release(secondPopped, nil)
}

func TestAcquire_DropExpiredIdle(t *testing.T) {
	dialCount := 0
	tc1 := newTrackConn()
	tc2 := newTrackConn()

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			dialCount++
			if dialCount == 1 {
				return tc1, nil
			}
			return tc2, nil
		},
		MaxOpen:     2,
		MaxIdle:     2,
		MaxLifetime: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c1, _ := p.Acquire(context.Background())
	p.Release(c1, nil)

	// Wait for connection to expire
	time.Sleep(70 * time.Millisecond)

	// Acquire should drop expired c1, close tc1, and dial new tc2
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	if c2 == c1 {
		t.Fatal("expected new connection, but got expired c1")
	}
	if dialCount != 2 {
		t.Fatalf("expected dialCount=2, got %d", dialCount)
	}
	if !tc1.isClosed() {
		t.Fatal("expected expired idle conn tc1 to be closed")
	}

	p.mu.Lock()
	if p.open != 1 {
		t.Fatalf("expected open=1, got %d", p.open)
	}
	p.mu.Unlock()

	p.Release(c2, nil)
}

func TestAcquire_DropClosedIdle(t *testing.T) {
	dialCount := 0
	tc1 := newTrackConn()
	tc2 := newTrackConn()

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			dialCount++
			if dialCount == 1 {
				return tc1, nil
			}
			return tc2, nil
		},
		MaxOpen: 2,
		MaxIdle: 2,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c1, _ := p.Acquire(context.Background())
	p.Release(c1, nil)

	// Mark c1 as closed while in idle
	p.mu.Lock()
	c1.closed = true
	p.mu.Unlock()

	// Acquire should drop closed c1 and dial tc2
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	if c2 == c1 {
		t.Fatal("expected fresh conn, got c1")
	}
	if dialCount != 2 {
		t.Fatalf("expected dialCount=2, got %d", dialCount)
	}
	if !tc1.isClosed() {
		t.Fatal("expected tc1 to be closed")
	}

	p.Release(c2, nil)
}

// --- Release Tests ---

func TestRelease_Basics(t *testing.T) {
	t.Run("NilConnIsNoOp", func(t *testing.T) {
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return newTrackConn(), nil
			},
			MaxOpen: 2,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		p.Release(nil, nil)

		p.mu.Lock()
		defer p.mu.Unlock()
		if p.open != 0 || len(p.idle) != 0 || len(p.sem) != 0 {
			t.Fatalf("unexpected state after releasing nil: open=%d, idle=%d, sem=%d",
				p.open, len(p.idle), len(p.sem))
		}
	})

	t.Run("NormalReleaseReturnsToIdle", func(t *testing.T) {
		tc := newTrackConn()
		p, err := NewPool(Config{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return tc, nil
			},
			MaxOpen: 2,
			MaxIdle: 2,
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		c, err := p.Acquire(context.Background())
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}

		p.Release(c, nil)

		// Verification of Conn state
		if !c.released {
			t.Fatal("expected c.released=true")
		}
		if c.closed {
			t.Fatal("expected c.closed=false")
		}
		if tc.isClosed() {
			t.Fatal("expected underlying conn to remain open")
		}

		// Verification of Pool state
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.open != 1 {
			t.Fatalf("expected p.open=1, got %d", p.open)
		}
		if len(p.idle) != 1 {
			t.Fatalf("expected len(p.idle)=1, got %d", len(p.idle))
		}
		if len(p.sem) != 0 {
			t.Fatalf("expected len(p.sem)=0 after release, got %d", len(p.sem))
		}
	})
}

func TestRelease_DoubleRelease(t *testing.T) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	p.Release(c, nil)

	// Second release must not deadlock or corrupt sem
	done := make(chan struct{})
	go func() {
		p.Release(c, nil)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("double release blocked/deadlocked")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle) != 1 {
		t.Fatalf("expected idle count to stay 1, got %d", len(p.idle))
	}
	if len(p.sem) != 0 {
		t.Fatalf("expected sem length 0, got %d", len(p.sem))
	}
}

func TestRelease_MaxIdleOverflow(t *testing.T) {
	tc1 := newTrackConn()
	tc2 := newTrackConn()
	count := 0

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			count++
			if count == 1 {
				return tc1, nil
			}
			return tc2, nil
		},
		MaxOpen: 2,
		MaxIdle: 1, // Only 1 idle connection allowed
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c1, _ := p.Acquire(context.Background())
	c2, _ := p.Acquire(context.Background())

	p.Release(c1, nil)
	// c1 is now in idle. Releasing c2 should overflow MaxIdle and close c2.
	p.Release(c2, nil)

	if !tc2.isClosed() {
		t.Fatal("expected c2 to be closed due to max_idle overflow")
	}
	if tc1.isClosed() {
		t.Fatal("expected c1 to remain open in idle")
	}
	if !c2.closed {
		t.Fatal("expected c2.closed=true")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 1 {
		t.Fatalf("expected open=1, got %d", p.open)
	}
	if len(p.idle) != 1 {
		t.Fatalf("expected len(idle)=1, got %d", len(p.idle))
	}
	if len(p.sem) != 0 {
		t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
	}
}

func TestRelease_Expired(t *testing.T) {
	tc := newTrackConn()
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return tc, nil
		},
		MaxOpen:     1,
		MaxLifetime: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, _ := p.Acquire(context.Background())
	time.Sleep(50 * time.Millisecond)

	p.Release(c, nil)

	if !tc.isClosed() {
		t.Fatal("expected expired conn to be closed on release")
	}
	if !c.closed {
		t.Fatal("expected c.closed=true")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 0 {
		t.Fatalf("expected open=0, got %d", p.open)
	}
	if len(p.idle) != 0 {
		t.Fatalf("expected len(idle)=0, got %d", len(p.idle))
	}
}

func TestRelease_BadConnErrors(t *testing.T) {
	badErrors := []struct {
		name string
		err  error
	}{
		{"ErrBadConn", ErrBadConn},
		{"ContextCanceled", context.Canceled},
		{"DeadlineExceeded", context.DeadlineExceeded},
		{"EOF", io.EOF},
		{"UnexpectedEOF", io.ErrUnexpectedEOF},
		{"ClosedPipe", io.ErrClosedPipe},
		{"NetOpError", &net.OpError{Op: "read", Err: syscall.ECONNRESET}},
		{"SyscallErrno", syscall.ECONNRESET},
	}

	for _, tt := range badErrors {
		t.Run(tt.name, func(t *testing.T) {
			tc := newTrackConn()
			p, err := NewPool(Config{
				Dial: func(ctx context.Context) (net.Conn, error) {
					return tc, nil
				},
				MaxOpen: 1,
			})
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}

			c, _ := p.Acquire(context.Background())
			p.Release(c, tt.err)

			if !tc.isClosed() {
				t.Fatalf("expected conn to be closed for bad error: %v", tt.err)
			}
			if !c.closed {
				t.Fatal("expected c.closed=true")
			}

			p.mu.Lock()
			defer p.mu.Unlock()
			if p.open != 0 {
				t.Fatalf("expected open=0, got %d", p.open)
			}
			if len(p.idle) != 0 {
				t.Fatalf("expected len(idle)=0, got %d", len(p.idle))
			}
			if len(p.sem) != 0 {
				t.Fatalf("expected len(sem)=0, got %d", len(p.sem))
			}
		})
	}
}

func TestRelease_NonBadConnError(t *testing.T) {
	tc := newTrackConn()
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return tc, nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, _ := p.Acquire(context.Background())
	appErr := errors.New("application level business logic failure")
	p.Release(c, appErr)

	// Non-bad conn error should NOT close connection; it should be returned to idle
	if tc.isClosed() {
		t.Fatal("expected connection to remain open on non-bad application error")
	}
	if c.closed {
		t.Fatal("expected c.closed=false")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 1 {
		t.Fatalf("expected open=1, got %d", p.open)
	}
	if len(p.idle) != 1 {
		t.Fatalf("expected len(idle)=1, got %d", len(p.idle))
	}
}

func TestRelease_PoolClosed(t *testing.T) {
	tc := newTrackConn()
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return tc, nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, _ := p.Acquire(context.Background())

	// Close pool while connection is in use
	_ = p.Close()

	// Release after pool was closed
	p.Release(c, nil)

	if !tc.isClosed() {
		t.Fatal("expected connection released after pool close to be closed")
	}
	if !c.closed {
		t.Fatal("expected c.closed=true")
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 0 {
		t.Fatalf("expected open=0, got %d", p.open)
	}
	if len(p.idle) != 0 {
		t.Fatalf("expected len(idle)=0, got %d", len(p.idle))
	}
}

// --- Close Tests ---

func TestClose_Basics(t *testing.T) {
	tc1 := newTrackConn()
	tc2 := newTrackConn()
	count := 0

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			count++
			if count == 1 {
				return tc1, nil
			}
			return tc2, nil
		},
		MaxOpen: 2,
		MaxIdle: 2,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c1, _ := p.Acquire(context.Background())
	c2, _ := p.Acquire(context.Background())
	p.Release(c1, nil)
	p.Release(c2, nil)

	// Both connections are currently in idle
	p.mu.Lock()
	if len(p.idle) != 2 || p.open != 2 {
		p.mu.Unlock()
		t.Fatalf("unexpected state before close: idle=%d, open=%d", len(p.idle), p.open)
	}
	p.mu.Unlock()

	err = p.Close()
	if err != nil {
		t.Fatalf("unexpected close err: %v", err)
	}

	if !tc1.isClosed() || !tc2.isClosed() {
		t.Fatalf("expected all idle conns to be closed: tc1=%v, tc2=%v", tc1.isClosed(), tc2.isClosed())
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		t.Fatal("expected p.closed=true")
	}
	if p.idle != nil {
		t.Fatalf("expected p.idle=nil, got %v", p.idle)
	}
	if p.open != 0 {
		t.Fatalf("expected p.open=0, got %d", p.open)
	}

	// Verify close_ch is closed
	select {
	case <-p.close_ch:
	default:
		t.Fatal("expected close_ch to be closed")
	}
}

func TestClose_Idempotent(t *testing.T) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	err1 := p.Close()
	if err1 != nil {
		t.Fatalf("first close err: %v", err1)
	}
	err2 := p.Close()
	if err2 != nil {
		t.Fatalf("second close err: %v", err2)
	}
}

func TestClose_UnblocksWaitingAcquire(t *testing.T) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, _ := p.Acquire(context.Background())

	acquireErrCh := make(chan error, 1)
	go func() {
		_, acqErr := p.Acquire(context.Background())
		acquireErrCh <- acqErr
	}()

	// Give the goroutine a moment to block on semaphore / select
	time.Sleep(20 * time.Millisecond)

	_ = p.Close()

	select {
	case err := <-acquireErrCh:
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("expected ErrPoolClosed, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Acquire did not unblock after pool Close()")
	}

	p.Release(c, nil)
}

func TestClose_ErrorPropagation(t *testing.T) {
	expectedErr := errors.New("close conn failure")
	tc := newTrackConn()
	tc.closeErr = expectedErr

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return tc, nil
		},
		MaxOpen: 1,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	c, _ := p.Acquire(context.Background())
	p.Release(c, nil)

	err = p.Close()
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected close error %v, got %v", expectedErr, err)
	}
}

// --- Concurrency & Invariants Test ---

func TestPool_Concurrent(t *testing.T) {
	const (
		maxOpen    = 4
		maxIdle    = 2
		workers    = 16
		iterations = 50
	)

	var activeConns int64
	var maxObservedActive int64

	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return newTrackConn(), nil
		},
		MaxOpen:     maxOpen,
		MaxIdle:     maxIdle,
		MaxLifetime: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				conn, err := p.Acquire(ctx)
				if err != nil {
					cancel()
					continue
				}

				cur := atomic.AddInt64(&activeConns, 1)
				for {
					maxObs := atomic.LoadInt64(&maxObservedActive)
					if cur <= maxObs || atomic.CompareAndSwapInt64(&maxObservedActive, maxObs, cur) {
						break
					}
				}

				// Small simulated work
				time.Sleep(time.Duration((workerID+j)%5) * time.Millisecond)

				atomic.AddInt64(&activeConns, -1)

				// Randomly simulate errors
				var releaseErr error
				if (workerID+j)%7 == 0 {
					releaseErr = ErrBadConn
				}

				p.Release(conn, releaseErr)
				cancel()
			}
		}(i)
	}

	wg.Wait()

	if maxObservedActive > int64(maxOpen) {
		t.Fatalf("invariant violated: active conns %d exceeded maxOpen %d", maxObservedActive, maxOpen)
	}

	_ = p.Close()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.open != 0 {
		t.Fatalf("expected open=0 after all released and closed, got %d", p.open)
	}
	if len(p.idle) != 0 {
		t.Fatalf("expected idle=0, got %d", len(p.idle))
	}
}

// --- is_bad_conn Unit Tests ---

func TestIsBadConn(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{"NilError", nil, false},
		{"ErrBadConn", ErrBadConn, true},
		{"ContextCanceled", context.Canceled, true},
		{"DeadlineExceeded", context.DeadlineExceeded, true},
		{"EOF", io.EOF, true},
		{"ErrUnexpectedEOF", io.ErrUnexpectedEOF, true},
		{"ErrClosedPipe", io.ErrClosedPipe, true},
		{"NetOpError", &net.OpError{Op: "read", Err: syscall.ECONNRESET}, true},
		{"NetDNSError", &net.DNSError{Err: "not found"}, true},
		{"SyscallErrno", syscall.ECONNRESET, true},
		{"RegularApplicationError", errors.New("business validation failed"), false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := is_bad_conn(tc.err)
			if got != tc.expected {
				t.Fatalf("is_bad_conn(%v) = %v, expected %v", tc.err, got, tc.expected)
			}
		})
	}
}

// --- Benchmarks ---

type noopConn struct{}

func (noopConn) Read(b []byte) (n int, err error)   { return 0, nil }
func (noopConn) Write(b []byte) (n int, err error)  { return len(b), nil }
func (noopConn) Close() error                       { return nil }
func (noopConn) LocalAddr() net.Addr                { return nil }
func (noopConn) RemoteAddr() net.Addr               { return nil }
func (noopConn) SetDeadline(t time.Time) error      { return nil }
func (noopConn) SetReadDeadline(t time.Time) error  { return nil }
func (noopConn) SetWriteDeadline(t time.Time) error { return nil }

func BenchmarkAcquireRelease_Sync(b *testing.B) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return noopConn{}, nil
		},
		MaxOpen: 10,
		MaxIdle: 10,
	})
	if err != nil {
		b.Fatalf("NewPool failed: %v", err)
	}
	defer p.Close()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		c, err := p.Acquire(ctx)
		if err != nil {
			b.Fatalf("Acquire failed: %v", err)
		}
		p.Release(c, nil)
	}
}

func BenchmarkAcquireRelease_Async(b *testing.B) {
	p, err := NewPool(Config{
		Dial: func(ctx context.Context) (net.Conn, error) {
			return noopConn{}, nil
		},
		MaxOpen: 100,
		MaxIdle: 100,
	})
	if err != nil {
		b.Fatalf("NewPool failed: %v", err)
	}
	defer p.Close()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c, err := p.Acquire(ctx)
			if err != nil {
				b.Errorf("Acquire failed: %v", err)
				return
			}
			p.Release(c, nil)
		}
	})
}
