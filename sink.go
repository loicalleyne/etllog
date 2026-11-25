package etllog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/loicalleyne/etllog/etllogpb"
)

// ErrClosed is returned by Sink.Write after Close has been called.
var ErrClosed = errors.New("etllog: sink closed")

// Sink is a log destination. Every destination (file, Kafka, BigQuery)
// implements it, and batching wraps it, so batching behaves the same everywhere.
type Sink interface {
	// Write delivers recs to the destination. Every record is checked with
	// ValidateRecord first; if any fails, nothing is written. It must be safe
	// for concurrent use and return ErrClosed after Close.
	Write(ctx context.Context, recs ...*etllogpb.JobRun) error
	// Close flushes anything buffered and releases resources. ctx bounds how
	// long that may take. Calling Close more than once is a no-op.
	Close(ctx context.Context) error
}

// validateAll runs ValidateRecord on every record, so each sink rejects the
// whole Write before sending anything, whether called from the CLI or a library.
func validateAll(recs []*etllogpb.JobRun) error {
	for i, r := range recs {
		if err := ValidateRecord(r); err != nil {
			return fmt.Errorf("etllog: record %d: %s", i, strings.TrimPrefix(err.Error(), "etllog: "))
		}
	}
	return nil
}
