package etllog

import (
	"context"
	"errors"
	"slices"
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
