package adapter

import (
	"context"
	"database/sql"
	"sync"
	"time"
)

type Pool struct {
	db *sql.DB
	mu sync.RWMutex
}

type PoolStats struct {
	MaxOpenConnections int
	OpenConnections    int
	InUse              int
	Idle               int
	WaitCount          int64
	WaitDuration       time.Duration
	MaxIdleClosed      int64
	MaxLifetimeClosed  int64
}

func NewPool(db *sql.DB) *Pool {
	return &Pool{
		db: db,
	}
}

func (p *Pool) Query(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.QueryContext(ctx, query, args...)
}

func (p *Pool) QueryRow(ctx context.Context, query string, args ...interface{}) *sql.Row {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.QueryRowContext(ctx, query, args...)
}

func (p *Pool) Exec(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.ExecContext(ctx, query, args...)
}

func (p *Pool) Begin(ctx context.Context) (*sql.Tx, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.BeginTx(ctx, nil)
}

func (p *Pool) Prepare(ctx context.Context, query string) (*sql.Stmt, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.Prepare(query)
}

func (p *Pool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.PrepareContext(ctx, query)
}

func (p *Pool) Ping(ctx context.Context) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.db.PingContext(ctx)
}

func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.db.Close()
}

func (p *Pool) Stats() PoolStats {
	p.mu.RLock()
	defer p.mu.RUnlock()

	stats := p.db.Stats()

	return PoolStats{
		MaxOpenConnections: stats.MaxOpenConnections,
		OpenConnections:    stats.OpenConnections,
		InUse:              stats.InUse,
		Idle:               stats.Idle,
		WaitCount:          stats.WaitCount,
		WaitDuration:       stats.WaitDuration,
		MaxIdleClosed:      stats.MaxIdleClosed,
		MaxLifetimeClosed:  stats.MaxLifetimeClosed,
	}
}

func (p *Pool) SetMaxOpenConns(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.db.SetMaxOpenConns(n)
}

func (p *Pool) SetMaxIdleConns(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.db.SetMaxIdleConns(n)
}

func (p *Pool) SetConnMaxLifetime(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.db.SetConnMaxLifetime(d)
}

func (p *Pool) SetConnMaxIdleTime(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.db.SetConnMaxIdleTime(d)
}
