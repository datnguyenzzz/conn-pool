package connpool

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"time"
)

var (
	ErrPoolClosed = errors.New("conn-pool: closed")
	ErrBadConn    = errors.New("conn-pool: bad connection")
)

type dial_fn func(ctx context.Context) (net.Conn, error)

type Config struct {
	Dial        dial_fn
	MaxOpen     int
	MaxIdle     int
	MaxLifetime time.Duration
}

type Conn struct {
	net.Conn
	created_at   time.Time
	last_used_at time.Time
	closed       bool
	released     bool
}

// Pool is a concurrency-safe resource pool
type Pool struct {
	mu           sync.Mutex
	idle         []*Conn
	dial         dial_fn
	open         int
	max_open     int
	max_idle     int
	max_lifetime time.Duration
	sem          chan struct{}
	close_ch     chan struct{}
	closed       bool
	wg           sync.WaitGroup
}

func NewPool(cfg Config) (*Pool, error) {
	if cfg.Dial == nil {
		return nil, errors.New("conn-pool: dial func is required")
	}

	if cfg.MaxOpen <= 0 {
		return nil, errors.New("pool: MaxOpen must be > 0")
	}

	if cfg.MaxIdle <= 0 || cfg.MaxIdle > cfg.MaxOpen {
		cfg.MaxIdle = cfg.MaxOpen
	}

	p := &Pool{
		dial:         cfg.Dial,
		idle:         make([]*Conn, 0, cfg.MaxIdle),
		max_open:     cfg.MaxOpen,
		max_idle:     cfg.MaxIdle,
		max_lifetime: cfg.MaxLifetime,
		sem:          make(chan struct{}, cfg.MaxOpen),
		close_ch:     make(chan struct{}),
	}

	return p, nil
}

// Acquire reserves a slot, reuses a hot idle connection, or dials a new one
func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// take token from the semaphore
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.close_ch:
		return nil, ErrPoolClosed
	case p.sem <- struct{}{}:
	}
	// reuse a hot idle conn (LIFO), drop expired or closed ones
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			<-p.sem
			return nil, ErrPoolClosed
		}
		if len(p.idle) == 0 {
			p.open += 1
			p.mu.Unlock()
			break
		}

		n := len(p.idle) - 1
		c := p.idle[n]
		p.idle[n] = nil
		p.idle = p.idle[:n]

		if p.is_expired(c) || c.closed {
			p.open -= 1
			p.mu.Unlock()
			_ = c.Conn.Close()
			continue
		}

		c.released = false
		c.last_used_at = time.Now()
		p.mu.Unlock()
		return c, nil
	}

	// dial a new connection
	raw, err := p.dial(ctx)
	if err != nil {
		p.mu.Lock()
		p.open -= 1
		p.mu.Unlock()
		<-p.sem
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.open -= 1
		p.mu.Unlock()
		_ = raw.Close()
		<-p.sem
		return nil, ErrPoolClosed
	}
	p.mu.Unlock()

	now := time.Now()
	return &Conn{Conn: raw, created_at: now, last_used_at: now}, nil
}

// Release returns the connection to idle or closes it, then frees the semaphore token
func (p *Pool) Release(c *Conn, err error) {
	if c == nil {
		return
	}

	p.mu.Lock()
	if c.released {
		p.mu.Unlock()
		return
	}

	c.released = true
	defer func() {
		<-p.sem
	}()
	var should_close bool
	if p.closed || p.is_expired(c) || c.closed || is_bad_conn(err) || len(p.idle) >= p.max_idle {
		should_close = true
		c.closed = true
		p.open -= 1
	} else {
		p.idle = append(p.idle, c)
	}
	p.mu.Unlock()
	if should_close {
		_ = c.Close()
	}
}

// Close marks the pool closed and terminates all idle connections
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.close_ch)

	idle := p.idle
	p.idle = nil
	p.open -= len(idle)
	p.mu.Unlock()

	var first_err error
	for _, c := range idle {
		if err := c.Conn.Close(); err != nil && first_err == nil {
			first_err = err
		}
	}
	return first_err
}

func (p *Pool) is_expired(c *Conn) bool {
	return p.max_lifetime > 0 && time.Since(c.created_at) >= p.max_lifetime
}

func is_bad_conn(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, ErrBadConn) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	if _, ok := errors.AsType[syscall.Errno](err); ok {
		return true
	}

	return false
}
