package etllog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/loicalleyne/etllog/etllogpb"
)

// FileSink appends records to a file as NDJSON: one protojson object per line.
type FileSink struct {
	mu     sync.Mutex
	f      syncFile
	closed bool
}

// syncFile is the part of *os.File the sink uses; tests wrap it.
type syncFile interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

var ndjson = protojson.MarshalOptions{} // compact; never emits newlines

// NewFileSink opens path for appending, creating it if needed. The parent
// directory must already exist.
func NewFileSink(path string) (*FileSink, error) {
	if path == "" {
		return nil, errors.New("etllog: file sink path is empty")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644) //nolint:gosec // path is operator-supplied config
	if err != nil {
		return nil, fmt.Errorf("etllog: open file sink: %w", err)
	}
	return &FileSink{f: f}, nil
}

// Write encodes all recs, appends them in a single write call (so
// concurrent writers never interleave lines) and fsyncs before returning,
// so a returned nil means the records survive a machine crash. Nothing is written if any
// record fails to encode or ctx is already done.
func (s *FileSink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := validateAll(recs); err != nil {
		return err
	}
	for i, r := range recs {
		b, err := ndjson.Marshal(r)
		if err != nil {
			return fmt.Errorf("etllog: encode record %d: %w", i, err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if n, err := s.f.Write(buf.Bytes()); err != nil {
		if n > 0 && n < buf.Len() {
			// End the partial line so the next record starts on its own
			// line. Truncating isn't safe: other processes may append.
			_, _ = s.f.Write([]byte{'\n'})
			// Some records are already in the file: a resend would
			// duplicate them, so tell the Batcher not to retry.
			return permanentError{fmt.Errorf("etllog: write file sink: partial write: %w", err)}
		}
		return fmt.Errorf("etllog: write file sink: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("etllog: sync file sink: %w", err)
	}
	return nil
}

// Close closes the file. Every Write already synced, so there is nothing
// left to flush.
func (s *FileSink) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.f.Close()
}
