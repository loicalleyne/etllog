package etllog

import (
	"context"
	"errors"

	"github.com/loicalleyne/etllog/etllogpb"
)

// ErrClosed is returned by Sink.Write after Close has been called.
var ErrClosed = errors.New("etllog: sink closed")

// Sink is a log destination. Every destination (file, Kafka, BigQuery)
// implements it, and batching wraps it, so batching behaves the same everywhere.
type Sink interface {
	// Write delivers recs to the destination. It must be safe for concurrent
	// use and return ErrClosed after Close.
	Write(ctx context.Context, recs ...*etllogpb.JobRun) error
	// Close flushes anything buffered and releases resources. ctx bounds how
	// long that may take. Calling Close more than once is a no-op.
	Close(ctx context.Context) error
}
