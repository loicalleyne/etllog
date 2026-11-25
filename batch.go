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
	// MaxRetries is how many times a failed batch is retried before it is
	// dropped (0 = no retries). Retries also apply in unbatched mode.
	// ErrClosed and context errors are not retried. When the sink returns a
	// *WriteError, the records it rejected are dropped and reported, and
	// only the rest are retried.
	MaxRetries int
	// RetryBackoff is the delay before the first retry, doubling on each
	// following one up to RetryMaxBackoff. Defaults: 500ms and 30s.
	RetryBackoff    time.Duration
	RetryMaxBackoff time.Duration
	// FlushTimeout bounds a flush not triggered by a Write call (interval or
	// context cancellation), retries included. Such a flush holds the
	// Batcher's lock, so without a bound a destination that is down would
	// block every Write until Close. Default: 30s.
	FlushTimeout time.Duration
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
// flush fails is retried per BatchOptions.MaxRetries, then dropped and the
// error reported. While a batch is being retried, Write calls (and the
// flushes behind them) wait, which keeps batches in order.
type Batcher struct {
	inner Sink
	opts  BatchOptions
	// ctx is used for background flushes. It outlives the ctx passed to
	// NewBatcher (so cancellation can still flush) and is cancelled when a
	// Close deadline passes, so a stuck flush can't hold the lock forever.
	ctx    context.Context //nolint:containedctx // lifetime context, used for background flushes
	cancel context.CancelFunc

	mu          sync.Mutex
	buf         []*etllogpb.JobRun
	bufBytes    int
	timer       *time.Timer
	gen         uint64 // bumped on every flush, so a stale timer can tell it is stale
	closed      bool
	errs        []error // background errors waiting for Close
	droppedErrs int     // background errors beyond maxStoredErrors
	stopCtx     func() bool
	// cancelDone is closed once the ctx-cancel callback has finished (or
	// can no longer run), so Close sees the error that callback reports.
	cancelDone chan struct{}
	cancelOnce sync.Once
}

func (b *Batcher) markCancelDone() { b.cancelOnce.Do(func() { close(b.cancelDone) }) }

// NewBatcher wraps inner. When ctx is cancelled the Batcher flushes, closes
// inner and rejects further writes, so a cancelled CLI run doesn't drop
// records. The Batcher owns inner: closing the Batcher closes inner.
func NewBatcher(ctx context.Context, inner Sink, opts BatchOptions) *Batcher {
	b := &Batcher{inner: inner, opts: opts, cancelDone: make(chan struct{})}
	b.ctx, b.cancel = context.WithCancel(context.WithoutCancel(ctx))
	b.stopCtx = context.AfterFunc(ctx, func() {
		fctx, cancel := b.backgroundCtx()
		err := b.shutdown(fctx)
		cancel()
		if err != nil && b.opts.OnError == nil {
			b.report(err) // stored for Close, so Close must wait for it
		}
		// Release Close before calling OnError: OnError may call Close.
		b.markCancelDone()
		if err != nil && b.opts.OnError != nil {
			b.opts.OnError(err)
		}
	})
	return b
}

// Write buffers copies of recs, so the caller may reuse them right away.
// It flushes whenever a limit is reached. Errors from
// those flushes are returned here.
func (b *Batcher) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateAll(recs); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	if b.opts.unbatched() {
		return b.writeWithRetry(ctx, recs)
	}
	var errs []error
	for _, r := range recs {
		// Copy: the caller may reuse or change r before the batch is sent.
		r = proto.Clone(r).(*etllogpb.JobRun) //nolint:forcetypeassert // Clone keeps the type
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
// Calling Close again is a no-op. When ctx ends, background flushes still in
// progress are abandoned too, so Close returns close to its deadline.
func (b *Batcher) Close(ctx context.Context) error {
	defer b.cancel() // closed: no background flush may run any more
	defer context.AfterFunc(ctx, b.cancel)()
	if b.stopCtx() {
		b.markCancelDone() // the callback will never run
	}
	// If the callback already started, wait for it to report its error,
	// or Close could return nil while that error is still on its way.
	// The ctx deadline cancels b.ctx (above), which bounds this wait.
	<-b.cancelDone
	err := b.shutdown(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.droppedErrs > 0 {
		b.errs = append(b.errs, fmt.Errorf("etllog: ... and %d more background flush errors", b.droppedErrs))
	}
	err = errors.Join(append(b.errs, err)...)
	b.errs, b.droppedErrs = nil, 0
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
			fctx, cancel := b.backgroundCtx()
			err = b.flushLocked(fctx)
			cancel()
		}
		b.mu.Unlock()
		if err != nil {
			b.report(err)
		}
	})
}

// backgroundCtx bounds a flush not triggered by a Write call.
func (b *Batcher) backgroundCtx() (context.Context, context.CancelFunc) {
	d := b.opts.FlushTimeout
	if d <= 0 {
		d = defaultFlushTimeout
	}
	return context.WithTimeout(b.ctx, d)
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
	if err := b.writeWithRetry(ctx, batch); err != nil {
		return fmt.Errorf("etllog: flush %d records: %w", len(batch), err)
	}
	return nil
}

const (
	defaultRetryBackoff    = 500 * time.Millisecond
	defaultRetryMaxBackoff = 30 * time.Second
	defaultFlushTimeout    = 30 * time.Second
)

// writeWithRetry writes recs to inner, retrying transient failures with
// exponential backoff. Records rejected through a *WriteError are dropped
// from later attempts and reported in the returned error.
func (b *Batcher) writeWithRetry(ctx context.Context, recs []*etllogpb.JobRun) error {
	delay := b.opts.RetryBackoff
	if delay <= 0 {
		delay = defaultRetryBackoff
	}
	maxDelay := b.opts.RetryMaxBackoff
	if maxDelay <= 0 {
		maxDelay = defaultRetryMaxBackoff
	}
	maxDelay = max(maxDelay, delay)
	var rejected []FailedRecord
	done := func(err error) error {
		if len(rejected) == 0 {
			return err
		}
		return &WriteError{Failed: rejected, Err: err}
	}
	for attempt := 0; ; attempt++ {
		err := b.inner.Write(ctx, recs...)
		var we *WriteError
		if errors.As(err, &we) && (len(we.Failed) > 0 || we.Written > 0) {
			// Skip what was stored and drop the rejected records. Indexes
			// that don't match an unwritten record are ignored; if that
			// leaves nothing to drop, resending would fail the same way
			// forever.
			written := min(max(we.Written, 0), len(recs))
			bad := make(map[int]bool, len(we.Failed))
			for _, f := range we.Failed {
				if f.Index >= written && f.Index < len(recs) && !bad[f.Index] {
					bad[f.Index] = true
					f.Record = recs[f.Index]
					rejected = append(rejected, f)
				}
			}
			if len(bad) == 0 && written == 0 {
				return done(err)
			}
			keep := make([]*etllogpb.JobRun, 0, len(recs)-written-len(bad))
			for i := written; i < len(recs); i++ {
				if !bad[i] {
					keep = append(keep, recs[i])
				}
			}
			recs = keep
			if len(recs) == 0 {
				return done(nil)
			}
			if len(bad) > 0 {
				continue // the rest was refused only because of the bad rows
			}
			// Only skipped what was written: the remaining error decides.
			err = we.Err
		}
		if err == nil || attempt >= b.opts.MaxRetries || !retryable(err) {
			return done(err)
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return done(fmt.Errorf("%w (giving up retry; last error: %w)", ctx.Err(), err))
		case <-t.C:
		}
		delay = min(delay*2, maxDelay)
	}
}

// permanentError marks a sink error that retrying can't fix.
type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

func retryable(err error) bool {
	var p permanentError
	return !errors.As(err, &p) && !errors.Is(err, ErrClosed) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// report handles an error from a background flush. b.mu must not be held,
// so OnError may call back into the Batcher.
func (b *Batcher) report(err error) {
	if b.opts.OnError != nil {
		b.opts.OnError(err)
		return
	}
	b.mu.Lock()
	if len(b.errs) < maxStoredErrors {
		b.errs = append(b.errs, err)
	} else {
		b.droppedErrs++
	}
	b.mu.Unlock()
}

// maxStoredErrors caps the background errors kept for Close when there is
// no OnError, so a long outage can't grow memory without bound.
const maxStoredErrors = 10
