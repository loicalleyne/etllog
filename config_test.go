package etllog

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/loicalleyne/etllog/etllogpb"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestConfigFromEnvDefaults(t *testing.T) {
	_, err := ConfigFromEnv(env(nil))
	if err == nil || !strings.Contains(err.Error(), "ETLLOG_SINK") {
		t.Fatalf("expected missing ETLLOG_SINK error, got %v", err)
	}
}

func TestConfigFromEnvFile(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK":                 "file",
		"ETLLOG_FILE_PATH":            "/tmp/x.ndjson",
		"ETLLOG_BATCH_MAX_RECORDS":    "500",
		"ETLLOG_BATCH_MAX_BYTES":      "1048576",
		"ETLLOG_BATCH_FLUSH_INTERVAL": "5s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{Sink: "file", FilePath: "/tmp/x.ndjson", Batch: BatchOptions{MaxRecords: 500, MaxBytes: 1 << 20, FlushInterval: 5 * time.Second}}
	if c.Sink != want.Sink || c.FilePath != want.FilePath || c.Batch.MaxRecords != 500 || c.Batch.MaxBytes != 1<<20 || c.Batch.FlushInterval != 5*time.Second {
		t.Fatalf("got %+v, want %+v", c, want)
	}
}

func TestConfigFromEnvErrors(t *testing.T) {
	for name, m := range map[string]map[string]string{
		"unknown sink":     {"ETLLOG_SINK": "s3"},
		"file no path":     {"ETLLOG_SINK": "file"},
		"bad records":      {"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", "ETLLOG_BATCH_MAX_RECORDS": "lots"},
		"negative records": {"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", "ETLLOG_BATCH_MAX_RECORDS": "-1"},
		"bad bytes":        {"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", "ETLLOG_BATCH_MAX_BYTES": "1MB"},
		"bad interval":     {"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", "ETLLOG_BATCH_FLUSH_INTERVAL": "5"},
	} {
		if _, err := ConfigFromEnv(env(m)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestConfigOpenFileBatched(t *testing.T) {
	path := t.TempDir() + "/log.ndjson"
	c := Config{Sink: "file", FilePath: path, Batch: BatchOptions{MaxRecords: 10}}
	s, err := c.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.(*Batcher); !ok {
		t.Fatalf("got %T, want *Batcher", s)
	}
	mustWrite(t, s, rec("a.1"))
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, path); len(got) != 1 {
		t.Fatalf("got %d records", len(got))
	}
}

func TestConfigOpenFileUnbatched(t *testing.T) {
	c := Config{Sink: "file", FilePath: t.TempDir() + "/log.ndjson"}
	s, err := c.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if _, ok := s.(*FileSink); !ok {
		t.Fatalf("got %T, want *FileSink", s)
	}
}

func TestParseEnums(t *testing.T) {
	for in, want := range map[string]etllogpb.Status{
		"success": etllogpb.Status_STATUS_SUCCESS, "FAIL": etllogpb.Status_STATUS_FAIL, "STATUS_ERROR": etllogpb.Status_STATUS_ERROR,
	} {
		if got, err := ParseStatus(in); err != nil || got != want {
			t.Errorf("ParseStatus(%q) = %v, %v", in, got, err)
		}
	}
	for _, bad := range []string{"", "ok", "unspecified"} {
		if _, err := ParseStatus(bad); err == nil {
			t.Errorf("ParseStatus(%q): expected error", bad)
		}
	}
	if got, err := ParseSystemType("postgresql"); err != nil || got != etllogpb.SystemType_SYSTEM_TYPE_POSTGRESQL {
		t.Errorf("ParseSystemType: %v, %v", got, err)
	}
	if _, err := ParseSystemType("oracle"); err == nil {
		t.Error("expected error for unknown system type")
	}
}

func TestValidateRecord(t *testing.T) {
	ok := &etllogpb.JobRun{JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS}
	if err := ValidateRecord(ok); err != nil {
		t.Fatal(err)
	}
	for name, r := range map[string]*etllogpb.JobRun{
		"nil":       nil,
		"bad name":  {JobName: "A B", Status: etllogpb.Status_STATUS_SUCCESS},
		"no status": {JobName: "a.b"},
	} {
		if err := ValidateRecord(r); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestConfigFromEnvRetry(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x",
		"ETLLOG_BATCH_MAX_RETRIES": "4", "ETLLOG_BATCH_RETRY_BACKOFF": "250ms", "ETLLOG_BATCH_RETRY_MAX_BACKOFF": "5s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Batch.MaxRetries != 4 || c.Batch.RetryBackoff != 250*time.Millisecond || c.Batch.RetryMaxBackoff != 5*time.Second {
		t.Fatalf("got %+v", c.Batch)
	}
	for _, kv := range [][2]string{{"ETLLOG_BATCH_MAX_RETRIES", "-1"}, {"ETLLOG_BATCH_RETRY_BACKOFF", "soon"}, {"ETLLOG_BATCH_RETRY_MAX_BACKOFF", "-1s"}} {
		if _, err := ConfigFromEnv(env(map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", kv[0]: kv[1]})); err == nil {
			t.Errorf("%s=%s: expected error", kv[0], kv[1])
		}
	}
}

func TestConfigOpenWrapsWhenOnlyRetriesSet(t *testing.T) {
	s, err := Config{Sink: SinkFile, FilePath: filepath.Join(t.TempDir(), "o.ndjson"), Batch: BatchOptions{MaxRetries: 2}}.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if _, ok := s.(*Batcher); !ok {
		t.Fatalf("got %T, want *Batcher", s)
	}
}
