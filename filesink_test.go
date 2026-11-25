package etllog

import (
	"bufio"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/loicalleyne/etllog/etllogpb"
)

var _ Sink = (*FileSink)(nil)

func rec(name string) *etllogpb.JobRun {
	return &etllogpb.JobRun{JobName: name, Status: etllogpb.Status_STATUS_SUCCESS}
}

func readLines(t *testing.T, path string) []*etllogpb.JobRun {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // test temp file
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []*etllogpb.JobRun
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		r := &etllogpb.JobRun{}
		if err := protojson.Unmarshal(sc.Bytes(), r); err != nil {
			t.Fatalf("line %q: %v", sc.Text(), err)
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestFileSinkWritesNDJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	s, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	want := []*etllogpb.JobRun{rec("a.one"), rec("a.two"), rec("a.three")}
	if err := s.Write(ctx, want[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, want[1:]...); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, path)
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("record %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

func TestFileSinkAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	ctx := context.Background()
	for _, name := range []string{"x.first", "x.second"} {
		s, err := NewFileSink(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Write(ctx, rec(name)); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := readLines(t, path); len(got) != 2 || got[0].GetJobName() != "x.first" || got[1].GetJobName() != "x.second" {
		t.Fatalf("expected both runs appended, got %v", got)
	}
}

func TestFileSinkWriteAfterClose(t *testing.T) {
	s, err := NewFileSink(filepath.Join(t.TempDir(), "log.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(ctx, rec("a.b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Close: got %v, want ErrClosed", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("second Close should be a no-op, got %v", err)
	}
}

func TestFileSinkCanceledContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	s, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Write(ctx, rec("a.b")); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, path); len(got) != 0 {
		t.Fatalf("expected nothing written, got %v", got)
	}
}

func TestFileSinkRejectsNil(t *testing.T) {
	s, err := NewFileSink(filepath.Join(t.TempDir(), "log.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if err := s.Write(context.Background(), rec("a.b"), nil); err == nil {
		t.Fatal("expected error for nil record")
	}
}

func TestNewFileSinkErrors(t *testing.T) {
	if _, err := NewFileSink(""); err == nil {
		t.Error("expected error for empty path")
	}
	if _, err := NewFileSink(filepath.Join(t.TempDir(), "missing", "log.ndjson")); err == nil {
		t.Error("expected error for missing directory")
	}
}

func TestFileSinkConcurrentWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	s, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const n = 50
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if err := s.Write(ctx, rec("c.one"), rec("c.two")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, path); len(got) != 2*n {
		t.Fatalf("got %d records, want %d", len(got), 2*n)
	}
}

// countingFile wraps the sink's file and counts Sync calls.
type countingFile struct {
	syncFile
	syncs   int
	syncErr error
}

func (c *countingFile) Sync() error {
	c.syncs++
	if c.syncErr != nil {
		return c.syncErr
	}
	return c.syncFile.Sync()
}

func TestFileSinkSyncsEveryWrite(t *testing.T) {
	s, err := NewFileSink(filepath.Join(t.TempDir(), "log.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	cf := &countingFile{syncFile: s.f}
	s.f = cf
	mustWrite(t, s, rec("a.one"))
	mustWrite(t, s, rec("a.two"), rec("a.three"))
	if cf.syncs != 2 {
		t.Fatalf("got %d syncs after 2 writes, want 2", cf.syncs)
	}
	cf.syncErr = errors.New("disk gone")
	if err := s.Write(context.Background(), rec("a.four")); !errors.Is(err, cf.syncErr) {
		t.Fatalf("sync error not returned: %v", err)
	}
}

// shortFile writes only half of the first write, then fails it, like a full disk.
type shortFile struct {
	syncFile
	failed bool
}

func (s *shortFile) Write(p []byte) (int, error) {
	if !s.failed {
		s.failed = true
		n, _ := s.syncFile.Write(p[:len(p)/2])
		return n, errors.New("no space left on device")
	}
	return s.syncFile.Write(p)
}

func TestFileSinkPartialWriteDoesNotCorruptNextRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	s, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	s.f = &shortFile{syncFile: s.f}
	if err := s.Write(context.Background(), rec("a.lost")); err == nil || retryable(err) {
		t.Fatalf("want a non-retryable error from the short write, got %v", err)
	}
	mustWrite(t, s, rec("a.kept"))
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path) //nolint:gosec // test-owned temp path
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	last := &etllogpb.JobRun{}
	if err := protojson.Unmarshal([]byte(lines[len(lines)-1]), last); err != nil || last.GetJobName() != "a.kept" {
		t.Fatalf("last line %q should be the intact a.kept record: %v", lines[len(lines)-1], err)
	}
}
