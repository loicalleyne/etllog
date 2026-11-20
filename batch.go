package etllog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/loicalleyne/etllog/etllogpb"
)

// BatchOptions sets when a Batcher flushes. A batch is sent when any
// non-zero limit is reached. With all limits zero, records pass straight
// through to the wrapped sink.
type BatchOptions struct {
	// MaxRecords flushes once this many records are buffered.
	MaxRecords int
	// MaxBytes caps a batch's size, measured as the sum of the records'
	// encoded protobuf sizes. A record that would push the batch past the
	// cap is held for the next batch; a single record larger than the cap
	// is sent on its own.
	MaxBytes int
	// FlushInterval is the longest a record waits in the buffer before
	// being flushed.
	FlushInterval time.Duration
	// OnError, if set, receives errors from flushes not triggered by a
	// Write call (interval, context cancellation). If nil, those errors are
	// kept and returned by Close.
	OnError func(error)
}

func (o BatchOptions) unbatched() bool {
	return o.MaxRecords <= 0 && o.MaxBytes <= 0 && o.FlushInterval <= 0
}

// Batcher is a Sink that buffers records and forwards them in batches to
// another Sink. Records leave in the order they were written. A batch whose
// flush fails is dropped and the error reported; it is not retried.
type Batcher struct {
	inner Sink
	opts  BatchOptions
	ctx   context.Context //nolint:containedctx // lifetime context, used for background flushes

	mu       sync.Mutex
	buf      []*etllogpb.JobRun
	bufBytes int
	timer    *time.Timer
	gen      uint64 // bumped on every flush, so a stale timer can tell it is stale
	closed   bool
	errs     []error // background errors waiting for Close
	stopCtx  func() bool
}

// NewBatcher wraps inner. When ctx is cancelled the Batcher flushes, closes
// inner and rejects further writes, so a cancelled CLI run doesn't drop
// records. The Batcher owns inner: closing the Batcher closes inner.
func NewBatcher(ctx context.Context, inner Sink, opts BatchOptions) *Batcher {
	b := &Batcher{inner: inner, opts: opts, ctx: context.WithoutCancel(ctx)}
	b.stopCtx = context.AfterFunc(ctx, func() {
		if err := b.shutdown(b.ctx); err != nil {
			b.report(err)
		}
	})
	return b
}

// Write buffers recs, flushing whenever a limit is reached. Errors from
// those flushes are returned here.
func (b *Batcher) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, r := range recs {
		if r == nil {
			return fmt.Errorf("etllog: record %d is nil", i)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if b.opts.unbatched() {
		return b.inner.Write(ctx, recs...)
	}
	var errs []error
	for _, r := range recs {
		size := proto.Size(r)
		if b.opts.MaxBytes > 0 && len(b.buf) > 0 && b.bufBytes+size > b.opts.MaxBytes {
			errs = append(errs, b.flushLocked(ctx))
		}
		b.buf = append(b.buf, r)
		b.bufBytes += size
		if len(b.buf) == 1 && b.opts.FlushInterval > 0 {
			b.startTimerLocked()
		}
		if (b.opts.MaxRecords > 0 && len(b.buf) >= b.opts.MaxRecords) ||
			(b.opts.MaxBytes > 0 && b.bufBytes >= b.opts.MaxBytes) {
			errs = append(errs, b.flushLocked(ctx))
		}
	}
	return errors.Join(errs...)
}

// Close flushes buffered records and closes the wrapped sink. ctx bounds
// both. It also returns background flush errors not passed to OnError.
// Calling Close again is a no-op.
func (b *Batcher) Close(ctx context.Context) error {
	b.stopCtx()
	err := b.shutdown(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	err = errors.Join(append(b.errs, err)...)
	b.errs = nil
	return err
}

func (b *Batcher) shutdown(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	return errors.Join(b.flushLocked(ctx), b.inner.Close(ctx))
}

func (b *Batcher) startTimerLocked() {
	gen := b.gen
	b.timer = time.AfterFunc(b.opts.FlushInterval, func() {
		b.mu.Lock()
		var err error
		if !b.closed && b.gen == gen {
			err = b.flushLocked(b.ctx)
		}
		b.mu.Unlock()
		if err != nil {
			b.report(err)
		}
	})
}

// flushLocked sends the buffer to inner and empties it. b.mu must be held,
// which also keeps batches in order.
func (b *Batcher) flushLocked(ctx context.Context) error {
	b.gen++
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if len(b.buf) == 0 {
		return nil
	}
	batch := b.buf
	b.buf, b.bufBytes = nil, 0
	if err := b.inner.Write(ctx, batch...); err != nil {
		return fmt.Errorf("etllog: flush %d records: %w", len(batch), err)
	}
	return nil
}

// report handles an error from a background flush. b.mu must not be held,
// so OnError may call back into the Batcher.
func (b *Batcher) report(err error) {
	if b.opts.OnError != nil {
		b.opts.OnError(err)
		return
	}
	b.mu.Lock()
	b.errs = append(b.errs, err)
	b.mu.Unlock()
}
