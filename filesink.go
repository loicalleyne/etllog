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
	f      *os.File
	closed bool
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

// Write encodes all recs and appends them in a single write call, so
// concurrent writers never interleave lines. Nothing is written if any
// record fails to encode or ctx is already done.
func (s *FileSink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var buf bytes.Buffer
	for i, r := range recs {
		if r == nil {
			return fmt.Errorf("etllog: record %d is nil", i)
		}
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
	if _, err := s.f.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("etllog: write file sink: %w", err)
	}
	return nil
}

// Close syncs and closes the file. Records are written unbuffered, so there
// is nothing else to flush.
func (s *FileSink) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.f.Sync(), s.f.Close())
}
