package etllog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/loicalleyne/etllog/etllogpb"
)

// fakeSink records each Write call as one batch.
type fakeSink struct {
	mu      sync.Mutex
	batches [][]*etllogpb.JobRun
	closed  int
	err     error // returned by Write when set
}

func (f *fakeSink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.batches = append(f.batches, append([]*etllogpb.JobRun(nil), recs...))
	return nil
}

func (f *fakeSink) Close(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return nil
}

func (f *fakeSink) sizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, len(f.batches))
	for i, b := range f.batches {
		out[i] = len(b)
	}
	return out
}

func (f *fakeSink) names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, b := range f.batches {
		for _, r := range b {
			out = append(out, r.GetJobName())
		}
	}
	return out
}

func mustWrite(t *testing.T, s Sink, recs ...*etllogpb.JobRun) {
	t.Helper()
	if err := s.Write(context.Background(), recs...); err != nil {
		t.Fatal(err)
	}
}

func TestBatcherUnbatchedPassesThrough(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{})
	mustWrite(t, b, rec("a.one"))
	mustWrite(t, b, rec("a.two"), rec("a.three"))
	if got := fs.sizes(); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("batches %v, want [1 2]", got)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestBatcherFlushesOnCount(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 3})
	mustWrite(t, b, rec("a.1"), rec("a.2"))
	if got := fs.sizes(); len(got) != 0 {
		t.Fatalf("flushed early: %v", got)
	}
	mustWrite(t, b, rec("a.3"))
	mustWrite(t, b, rec("a.4"))
	if got := fs.sizes(); !slices.Equal(got, []int{3}) {
		t.Fatalf("batches %v, want [3]", got)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fs.sizes(); !slices.Equal(got, []int{3, 1}) {
		t.Fatalf("after Close batches %v, want [3 1]", got)
	}
}

func TestBatcherFlushesOnBytes(t *testing.T) {
	fs := &fakeSink{}
	size := proto.Size(rec("a.1"))
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxBytes: 2*size + 1})
	mustWrite(t, b, rec("a.1"), rec("a.2"))
	if got := fs.sizes(); len(got) != 0 {
		t.Fatalf("flushed early: %v", got)
	}
	// a.3 would push the batch past MaxBytes, so the first two go out without it.
	mustWrite(t, b, rec("a.3"))
	if got := fs.sizes(); !slices.Equal(got, []int{2}) {
		t.Fatalf("batches %v, want [2]", got)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fs.sizes(); !slices.Equal(got, []int{2, 1}) {
		t.Fatalf("after Close batches %v, want [2 1]", got)
	}
}

func TestBatcherOversizeRecordSentAlone(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxBytes: 1})
	mustWrite(t, b, rec("a.1"), rec("a.2"))
	if got := fs.sizes(); !slices.Equal(got, []int{1, 1}) {
		t.Fatalf("batches %v, want [1 1]", got)
	}
	_ = b.Close(context.Background())
}

func TestBatcherRejectsNil(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 10})
	if err := b.Write(context.Background(), rec("a.1"), nil); err == nil {
		t.Fatal("expected error for nil record")
	}
	_ = b.Close(context.Background())
	if got := fs.names(); len(got) != 0 {
		t.Fatalf("nothing should be written, got %v", got)
	}
}

func TestBatcherFlushesOnInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &fakeSink{}
		b := NewBatcher(context.Background(), fs, BatchOptions{FlushInterval: time.Second, MaxRecords: 100})
		mustWrite(t, b, rec("a.1"), rec("a.2"))
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		if got := fs.sizes(); len(got) != 0 {
			t.Fatalf("flushed early: %v", got)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if got := fs.sizes(); !slices.Equal(got, []int{2}) {
			t.Fatalf("batches %v, want [2]", got)
		}
		// An empty buffer doesn't produce empty flushes.
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if got := fs.sizes(); !slices.Equal(got, []int{2}) {
			t.Fatalf("batches %v, want [2]", got)
		}
		if err := b.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBatcherFlushesOnContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &fakeSink{}
		ctx, cancel := context.WithCancel(context.Background())
		b := NewBatcher(ctx, fs, BatchOptions{MaxRecords: 100})
		mustWrite(t, b, rec("a.1"), rec("a.2"))
		cancel()
		synctest.Wait()
		if got := fs.sizes(); !slices.Equal(got, []int{2}) {
			t.Fatalf("batches %v, want [2]", got)
		}
		if fs.closed != 1 {
			t.Fatalf("inner sink closed %d times, want 1", fs.closed)
		}
		if err := b.Write(context.Background(), rec("a.3")); !errors.Is(err, ErrClosed) {
			t.Fatalf("Write after cancel: got %v, want ErrClosed", err)
		}
		if err := b.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if fs.closed != 1 {
			t.Fatalf("inner sink closed %d times, want 1", fs.closed)
		}
	})
}

func TestBatcherCloseFlushesAndClosesOnce(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 100})
	mustWrite(t, b, rec("a.1"))
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fs.sizes(); !slices.Equal(got, []int{1}) || fs.closed != 1 {
		t.Fatalf("batches %v closed %d, want [1] and 1", got, fs.closed)
	}
	if err := b.Write(context.Background(), rec("a.2")); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestBatcherSyncFlushErrorReturned(t *testing.T) {
	boom := errors.New("boom")
	fs := &fakeSink{err: boom}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 2})
	mustWrite(t, b, rec("a.1"))
	if err := b.Write(context.Background(), rec("a.2")); !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
	_ = b.Close(context.Background())
}

func TestBatcherBackgroundErrorReturnedFromClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		fs := &fakeSink{err: boom}
		b := NewBatcher(context.Background(), fs, BatchOptions{FlushInterval: time.Second})
		mustWrite(t, b, rec("a.1"))
		time.Sleep(time.Second)
		synctest.Wait()
		if err := b.Close(context.Background()); !errors.Is(err, boom) {
			t.Fatalf("Close: got %v, want boom", err)
		}
	})
}

func TestBatcherOnErrorCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		fs := &fakeSink{err: boom}
		var got []error
		b := NewBatcher(context.Background(), fs, BatchOptions{
			FlushInterval: time.Second,
			OnError:       func(err error) { got = append(got, err) },
		})
		mustWrite(t, b, rec("a.1"))
		time.Sleep(time.Second)
		synctest.Wait()
		if len(got) != 1 || !errors.Is(got[0], boom) {
			t.Fatalf("OnError got %v", got)
		}
		if err := b.Close(context.Background()); err != nil {
			t.Fatalf("Close should not repeat reported errors, got %v", err)
		}
	})
}

func TestBatcherPreservesOrderUnderConcurrency(t *testing.T) {
	fs := &fakeSink{}
	b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 7})
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 10 {
				if err := b.Write(context.Background(), rec("c.x")); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(fs.names()); n != 200 {
		t.Fatalf("got %d records, want 200", n)
	}
	for _, s := range fs.sizes() {
		if s > 7 {
			t.Fatalf("batch of %d exceeds MaxRecords", s)
		}
	}
}

// flakySink fails the first `fails` Write calls with err, then delegates.
type flakySink struct {
	fakeSink
	fails    int
	failErr  error
	attempts []time.Time
}

func (f *flakySink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	f.mu.Lock()
	f.attempts = append(f.attempts, time.Now())
	if f.fails > 0 {
		f.fails--
		f.mu.Unlock()
		return f.failErr
	}
	f.mu.Unlock()
	return f.fakeSink.Write(ctx, recs...)
}

func (f *flakySink) gaps() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []time.Duration
	for i := 1; i < len(f.attempts); i++ {
		out = append(out, f.attempts[i].Sub(f.attempts[i-1]))
	}
	return out
}

func TestBatcherRetriesWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &flakySink{fails: 3, failErr: errors.New("unavailable")}
		b := NewBatcher(context.Background(), fs, BatchOptions{
			MaxRecords: 2, MaxRetries: 3, RetryBackoff: time.Second, RetryMaxBackoff: 3 * time.Second,
		})
		mustWrite(t, b, rec("a.one"), rec("a.two"))
		if got := fs.names(); !slices.Equal(got, []string{"a.one", "a.two"}) {
			t.Fatalf("got %v", got)
		}
		if got, want := fs.gaps(), []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}; !slices.Equal(got, want) {
			t.Fatalf("backoff gaps %v, want %v", got, want)
		}
	})
}

func TestBatcherGivesUpAfterMaxRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("unavailable")
		fs := &flakySink{fails: 100, failErr: boom}
		b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 1, MaxRetries: 2, RetryBackoff: time.Second})
		if err := b.Write(context.Background(), rec("a.x")); !errors.Is(err, boom) {
			t.Fatalf("got %v, want boom", err)
		}
		if n := len(fs.attempts); n != 3 {
			t.Fatalf("got %d attempts, want 3", n)
		}
		// The batch was dropped: the next one goes out alone.
		fs.fails = 0
		mustWrite(t, b, rec("a.y"))
		if got := fs.names(); !slices.Equal(got, []string{"a.y"}) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestBatcherNoRetryOnPermanentErrors(t *testing.T) {
	for name, perm := range map[string]error{
		"closed":   ErrClosed,
		"canceled": context.Canceled,
		"deadline": context.DeadlineExceeded,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs := &flakySink{fails: 100, failErr: fmt.Errorf("wrapped: %w", perm)}
				b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 1, MaxRetries: 5, RetryBackoff: time.Second})
				if err := b.Write(context.Background(), rec("a.x")); !errors.Is(err, perm) {
					t.Fatalf("got %v", err)
				}
				if n := len(fs.attempts); n != 1 {
					t.Fatalf("got %d attempts, want 1", n)
				}
			})
		})
	}
}

func TestBatcherRetriesOnlyAcceptedRecordsAfterWriteError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recs := []*etllogpb.JobRun{rec("a.ok1"), rec("a.bad"), rec("a.ok2")}
		fs := &flakySink{fails: 1, failErr: &WriteError{Failed: []FailedRecord{{Index: 1, Record: recs[1], Reason: "bad"}}}}
		b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 3, MaxRetries: 2, RetryBackoff: time.Second})
		err := b.Write(context.Background(), recs...)
		var we *WriteError
		if !errors.As(err, &we) || len(we.Failed) != 1 || we.Failed[0].Record.GetJobName() != "a.bad" {
			t.Fatalf("want the rejected record reported, got %v", err)
		}
		if got := fs.names(); !slices.Equal(got, []string{"a.ok1", "a.ok2"}) {
			t.Fatalf("got %v", got)
		}
	})
}

func TestBatcherRetryStopsOnContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &flakySink{fails: 100, failErr: errors.New("unavailable")}
		b := NewBatcher(context.Background(), fs, BatchOptions{MaxRecords: 1, MaxRetries: 10, RetryBackoff: time.Minute})
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		if err := b.Write(ctx, rec("a.x")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if n := len(fs.attempts); n != 2 {
			t.Fatalf("got %d attempts, want 2; gaps %v", n, fs.gaps())
		}
	})
}

func TestBatcherRetriesWhenUnbatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := &flakySink{fails: 1, failErr: errors.New("unavailable")}
		b := NewBatcher(context.Background(), fs, BatchOptions{MaxRetries: 1, RetryBackoff: time.Second})
		mustWrite(t, b, rec("a.x"))
		if got := fs.names(); !slices.Equal(got, []string{"a.x"}) {
			t.Fatalf("got %v", got)
		}
	})
}

// hangSink blocks every Write until its ctx is done, like a destination
// that is down and retried forever.
type hangSink struct{ started chan struct{} }

func (h *hangSink) Write(ctx context.Context, _ ...*etllogpb.JobRun) error {
	select {
	case h.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}
func (h *hangSink) Close(context.Context) error { return nil }

// These two use real time: synctest's clock can't advance while Close waits
// on the Batcher's mutex, which is exactly the situation under test.

// closeWithin closes b with a short deadline and fails if Close overruns it.
func closeWithin(t *testing.T, b *Batcher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.Close(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close error = %v, want the abandoned flush reported", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close still blocked 5s after its 100ms deadline")
	}
}

func TestBatcherCloseDeadlineStopsStuckIntervalFlush(t *testing.T) {
	h := &hangSink{started: make(chan struct{}, 1)}
	b := NewBatcher(context.Background(), h, BatchOptions{FlushInterval: time.Millisecond})
	if err := b.Write(context.Background(), rec("a.one")); err != nil {
		t.Fatal(err)
	}
	<-h.started // interval flush is stuck, holding the lock
	closeWithin(t, b)
}

func TestBatcherCopiesBufferedRecords(t *testing.T) {
	f := &fakeSink{}
	b := NewBatcher(context.Background(), f, BatchOptions{MaxRecords: 2})
	r := rec("a.one")
	mustWrite(t, b, r)
	r.JobName = "a.two" // caller reuses the record
	mustWrite(t, b, r)
	if got, want := f.names(), []string{"a.one", "a.two"}; !slices.Equal(got, want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
}

func TestBatcherFlushTimeoutUnblocksWrite(t *testing.T) {
	h := &hangSink{started: make(chan struct{}, 1)}
	b := NewBatcher(context.Background(), h, BatchOptions{FlushInterval: time.Millisecond, FlushTimeout: 50 * time.Millisecond})
	mustWrite(t, b, rec("a.one"))
	<-h.started // interval flush is stuck, holding the lock
	done := make(chan error, 1)
	go func() { done <- b.Write(context.Background(), rec("a.two")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Write: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write still blocked 5s after a 50ms flush timeout")
	}
	closeWithin(t, b) // reports the timed-out flush (and the stuck second one)
}

func TestBatcherCloseDeadlineStopsStuckCancelFlush(t *testing.T) {
	h := &hangSink{started: make(chan struct{}, 1)}
	ctx, cancelRun := context.WithCancel(context.Background())
	b := NewBatcher(ctx, h, BatchOptions{MaxRecords: 10})
	if err := b.Write(context.Background(), rec("a.one")); err != nil {
		t.Fatal(err)
	}
	cancelRun()
	<-h.started // shutdown flush is stuck in the background
	closeWithin(t, b)
}

// gateSink blocks Write until release is closed, then fails.
type gateSink struct{ started, release chan struct{} }

func (g *gateSink) Write(context.Context, ...*etllogpb.JobRun) error {
	close(g.started)
	<-g.release
	return errors.New("destination down")
}
func (g *gateSink) Close(context.Context) error { return nil }

// A Close racing the ctx-cancel flush must still return that flush's error.
// synctest.Wait returns only once every goroutine is blocked on a channel:
// the flush on release and Close on the Batcher's cancelDone. So Close is
// known to be waiting before the flush is let go, with no sleep. If Close
// stopped waiting it would block on the mutex instead, which synctest.Wait
// never treats as idle, so a real-time limit turns that hang into a failure.
func TestBatcherCloseReturnsCancelFlushError(t *testing.T) {
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		synctest.Test(t, testCloseReturnsCancelFlushError)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not wait for the cancel flush (test hung)")
	}
}

func testCloseReturnsCancelFlushError(t *testing.T) {
	g := &gateSink{started: make(chan struct{}), release: make(chan struct{})}
	ctx, cancelRun := context.WithCancel(context.Background())
	b := NewBatcher(ctx, g, BatchOptions{MaxRecords: 10})
	mustWrite(t, b, rec("a.one"))
	cancelRun()
	<-g.started // the cancel flush is running
	done := make(chan error, 1)
	go func() { done <- b.Close(context.Background()) }()
	synctest.Wait() // Close is now waiting for the cancel flush
	select {
	case err := <-done:
		t.Fatalf("Close returned %v before the cancel flush finished", err)
	default:
	}
	close(g.release)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "destination down") {
		t.Fatalf("Close error = %v, want the cancel flush error", err)
	}
}

// OnError may call Close while the ctx-cancel flush is reporting.
func TestBatcherCloseFromOnErrorDoesNotHang(t *testing.T) {
	g := &gateSink{started: make(chan struct{}), release: make(chan struct{})}
	close(g.release)
	ctx, cancelRun := context.WithCancel(context.Background())
	var b *Batcher
	done := make(chan error, 1)
	b = NewBatcher(ctx, g, BatchOptions{MaxRecords: 10, OnError: func(error) {
		done <- b.Close(context.Background())
	}})
	mustWrite(t, b, rec("a.one"))
	cancelRun()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from OnError hung")
	}
}

// badIndexSink always rejects a record index that doesn't exist, like a
// buggy third-party sink. It stops after 100 calls so the test can't hang.
type badIndexSink struct{ calls int }

func (s *badIndexSink) Write(_ context.Context, recs ...*etllogpb.JobRun) error {
	s.calls++
	if s.calls > 100 {
		return errors.New("spun")
	}
	return &WriteError{Failed: []FailedRecord{{Index: len(recs) + 5, Reason: "bogus"}}}
}
func (s *badIndexSink) Close(context.Context) error { return nil }

func TestBatcherWriteErrorWithBadIndexesDoesNotSpin(t *testing.T) {
	s := &badIndexSink{}
	b := NewBatcher(context.Background(), s, BatchOptions{MaxRetries: 3})
	err := b.Write(context.Background(), rec("a.one"), rec("a.two"))
	if s.calls != 1 {
		t.Fatalf("sink called %d times, want 1 (nothing could be dropped, so no resend)", s.calls)
	}
	var we *WriteError
	if !errors.As(err, &we) {
		t.Fatalf("got %v, want the sink's *WriteError", err)
	}
}

func TestBatcherWriteErrorIgnoresOutOfRangeIndexes(t *testing.T) {
	inner := &rejectOnce{bad: []int{1, 99}}
	b := NewBatcher(context.Background(), inner, BatchOptions{MaxRecords: 3})
	err := b.Write(context.Background(), rec("a.zero"), rec("a.one"), rec("a.two"))
	var we *WriteError
	if !errors.As(err, &we) || len(we.Failed) != 1 || we.Failed[0].Index != 1 {
		t.Fatalf("got %v, want only the in-range rejected record reported", err)
	}
	if got := inner.sizes(); !slices.Equal(got, []int{2}) {
		t.Fatalf("resent batches %v, want [2]", got)
	}
}

// rejectOnce rejects the given indexes on its first Write, then accepts.
type rejectOnce struct {
	fakeSink
	bad  []int
	done bool
}

func (r *rejectOnce) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if !r.done {
		r.done = true
		we := &WriteError{}
		for _, i := range r.bad {
			f := FailedRecord{Index: i, Reason: "bad"}
			if i < len(recs) {
				f.Record = recs[i]
			}
			we.Failed = append(we.Failed, f)
		}
		return we
	}
	return r.fakeSink.Write(ctx, recs...)
}

func TestBatcherCapsStoredBackgroundErrors(t *testing.T) {
	b := NewBatcher(context.Background(), &fakeSink{}, BatchOptions{})
	for i := range 1000 {
		b.report(fmt.Errorf("flush %d", i))
	}
	b.mu.Lock()
	n := len(b.errs)
	b.mu.Unlock()
	if n > maxStoredErrors {
		t.Fatalf("stored %d errors, want at most %d", n, maxStoredErrors)
	}
	err := b.Close(context.Background())
	if err == nil || !strings.Contains(err.Error(), "flush 0") || !strings.Contains(err.Error(), "990 more") {
		t.Fatalf("got %v", err)
	}
}

// halfThenOK stores the first record of its first Write, then fails the
// rest with a transient error; later Writes succeed.
type halfThenOK struct {
	fakeSink
	calls int
}

func (h *halfThenOK) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	h.calls++
	if h.calls == 1 {
		_ = h.fakeSink.Write(ctx, recs[0])
		return &WriteError{Written: 1, Err: errors.New("connection reset")}
	}
	return h.fakeSink.Write(ctx, recs...)
}

func TestBatcherRetrySkipsAlreadyWrittenRecords(t *testing.T) {
	inner := &halfThenOK{}
	b := NewBatcher(context.Background(), inner, BatchOptions{MaxRetries: 2, RetryBackoff: time.Millisecond})
	if err := b.Write(context.Background(), rec("a.zero"), rec("a.one"), rec("a.two")); err != nil {
		t.Fatal(err)
	}
	if names := inner.names(); !slices.Equal(names, []string{"a.zero", "a.one", "a.two"}) {
		t.Fatalf("stored %v, want each record exactly once", names)
	}
}
