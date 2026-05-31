package adapter

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

type Adapter struct {
	pool    *Pool
	metrics *Metrics
	mu      sync.RWMutex
}

type Config struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

func New(cfg Config) (*Adapter, error) {
	dsn := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database)

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}

	pool := NewPool(db)
	metrics := NewMetrics()

	return &Adapter{
		pool:    pool,
		metrics: metrics,
	}, nil
}

func (a *Adapter) Query(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	start := time.Now()
	defer func() {
		a.metrics.RecordQuery(time.Since(start))
	}()

	return a.pool.Query(ctx, query, args...)
}

func (a *Adapter) QueryRow(ctx context.Context, query string, args ...interface{}) *sql.Row {
	start := time.Now()
	defer func() {
		a.metrics.RecordQuery(time.Since(start))
	}()

	return a.pool.QueryRow(ctx, query, args...)
}

func (a *Adapter) Exec(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	start := time.Now()
	defer func() {
		a.metrics.RecordExec(time.Since(start))
	}()

	return a.pool.Exec(ctx, query, args...)
}

func (a *Adapter) Begin(ctx context.Context) (*sql.Tx, error) {
	start := time.Now()
	defer func() {
		a.metrics.RecordTransaction(time.Since(start))
	}()

	return a.pool.Begin(ctx)
}

func (a *Adapter) Close() error {
	return a.pool.Close()
}

func (a *Adapter) Stats() PoolStats {
	return a.pool.Stats()
}

func (a *Adapter) Metrics() MetricsSnapshot {
	return a.metrics.Snapshot()
}

func (a *Adapter) Health(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return a.pool.Ping(ctx)
}

func (a *Adapter) Transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := a.Begin(ctx)
	if err != nil {
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			tx.Rollback()
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}

	return tx.Commit()
}

func (a *Adapter) Prepare(ctx context.Context, query string) (*sql.Stmt, error) {
	return a.pool.Prepare(ctx, query)
}

func (a *Adapter) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return a.pool.PrepareContext(ctx, query)
}

type QueryBuilder struct {
	adapter *Adapter
	query   string
	args    []interface{}
}

func (a *Adapter) NewQueryBuilder() *QueryBuilder {
	return &QueryBuilder{
		adapter: a,
		args:    make([]interface{}, 0),
	}
}

func (qb *QueryBuilder) Query(query string) *QueryBuilder {
	qb.query = query
	return qb
}

func (qb *QueryBuilder) Args(args ...interface{}) *QueryBuilder {
	qb.args = append(qb.args, args...)
	return qb
}

func (qb *QueryBuilder) Exec(ctx context.Context) (sql.Result, error) {
	return qb.adapter.Exec(ctx, qb.query, qb.args...)
}

func (qb *QueryBuilder) QueryRows(ctx context.Context) (*sql.Rows, error) {
	return qb.adapter.Query(ctx, qb.query, qb.args...)
}

func (qb *QueryBuilder) QueryRow(ctx context.Context) *sql.Row {
	return qb.adapter.QueryRow(ctx, qb.query, qb.args...)
}
