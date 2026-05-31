package adapter

import (
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	queryCount       atomic.Int64
	execCount        atomic.Int64
	transactionCount atomic.Int64
	errorCount       atomic.Int64
	totalQueryTime   atomic.Int64
	totalExecTime    atomic.Int64
	mu               sync.RWMutex
}

type MetricsSnapshot struct {
	QueryCount       int64
	ExecCount        int64
	TransactionCount int64
	ErrorCount       int64
	AvgQueryTime     time.Duration
	AvgExecTime      time.Duration
}

func NewMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) RecordQuery(duration time.Duration) {
	m.queryCount.Add(1)
	m.totalQueryTime.Add(int64(duration))
}

func (m *Metrics) RecordExec(duration time.Duration) {
	m.execCount.Add(1)
	m.totalExecTime.Add(int64(duration))
}

func (m *Metrics) RecordTransaction(duration time.Duration) {
	m.transactionCount.Add(1)
}

func (m *Metrics) RecordError() {
	m.errorCount.Add(1)
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	queryCount := m.queryCount.Load()
	execCount := m.execCount.Load()
	totalQueryTime := m.totalQueryTime.Load()
	totalExecTime := m.totalExecTime.Load()

	var avgQueryTime time.Duration
	if queryCount > 0 {
		avgQueryTime = time.Duration(totalQueryTime / queryCount)
	}

	var avgExecTime time.Duration
	if execCount > 0 {
		avgExecTime = time.Duration(totalExecTime / execCount)
	}

	return MetricsSnapshot{
		QueryCount:       queryCount,
		ExecCount:        execCount,
		TransactionCount: m.transactionCount.Load(),
		ErrorCount:       m.errorCount.Load(),
		AvgQueryTime:     avgQueryTime,
		AvgExecTime:      avgExecTime,
	}
}

func (m *Metrics) Reset() {
	m.queryCount.Store(0)
	m.execCount.Store(0)
	m.transactionCount.Store(0)
	m.errorCount.Store(0)
	m.totalQueryTime.Store(0)
	m.totalExecTime.Store(0)
}
