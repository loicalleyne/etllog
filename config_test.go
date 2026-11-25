package etllog

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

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
	zero := &etllogpb.JobRun{JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, RowsAffected: proto.Int64(0), BytesMoved: proto.Int64(0)}
	if err := ValidateRecord(zero); err != nil {
		t.Fatalf("zero counts are valid: %v", err)
	}
	same := timestamppb.New(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC))
	if err := ValidateRecord(&etllogpb.JobRun{JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, StartedAt: same, EndedAt: same}); err != nil {
		t.Fatalf("equal start and end are valid: %v", err)
	}
	for name, r := range map[string]*etllogpb.JobRun{
		"nil":                 nil,
		"bad name":            {JobName: "A B", Status: etllogpb.Status_STATUS_SUCCESS},
		"no status":           {JobName: "a.b"},
		"neg rows":            {JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, RowsAffected: proto.Int64(-1)},
		"neg bytes":           {JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, BytesMoved: proto.Int64(-5)},
		"unknown status":      {JobName: "a.b", Status: etllogpb.Status(99)},
		"unknown source type": {JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, SourceType: etllogpb.SystemType(99)},
		"unknown dest type":   {JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS, DestType: etllogpb.SystemType(-1)},
		"started_at out of range": {
			JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS,
			StartedAt: &timestamppb.Timestamp{Seconds: 1e12},
		},
		"ended_at bad nanos": {
			JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS,
			EndedAt: &timestamppb.Timestamp{Nanos: -1},
		},
		"start after end": {
			JobName: "a.b", Status: etllogpb.Status_STATUS_SUCCESS,
			StartedAt: timestamppb.New(time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)),
			EndedAt:   timestamppb.New(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)),
		},
	} {
		if err := ValidateRecord(r); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestConfigFromEnvRetry(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x",
		"ETLLOG_BATCH_MAX_RETRIES": "4", "ETLLOG_BATCH_RETRY_BACKOFF": "250ms", "ETLLOG_BATCH_RETRY_MAX_BACKOFF": "5s", "ETLLOG_BATCH_FLUSH_TIMEOUT": "7s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Batch.MaxRetries != 4 || c.Batch.RetryBackoff != 250*time.Millisecond || c.Batch.RetryMaxBackoff != 5*time.Second || c.Batch.FlushTimeout != 7*time.Second {
		t.Fatalf("got %+v", c.Batch)
	}
	for _, kv := range [][2]string{{"ETLLOG_BATCH_MAX_RETRIES", "-1"}, {"ETLLOG_BATCH_RETRY_BACKOFF", "soon"}, {"ETLLOG_BATCH_RETRY_MAX_BACKOFF", "-1s"}, {"ETLLOG_BATCH_FLUSH_TIMEOUT", "-1s"}} {
		if _, err := ConfigFromEnv(env(map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x", kv[0]: kv[1]})); err == nil {
			t.Errorf("%s=%s: expected error", kv[0], kv[1])
		}
	}
}

func TestSinksRejectInvalidRecords(t *testing.T) {
	bad := &etllogpb.JobRun{JobName: "a.b"} // no status
	for name, batch := range map[string]BatchOptions{"unbatched": {}, "batched": {MaxRecords: 10}} {
		path := filepath.Join(t.TempDir(), "o.ndjson")
		s, err := Config{Sink: SinkFile, FilePath: path, Batch: batch}.Open(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Write(context.Background(), rec("a.ok"), bad); err == nil || !strings.Contains(err.Error(), "record 1") {
			t.Errorf("%s: got %v, want record 1 rejected", name, err)
		}
		if err := s.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		if b, _ := os.ReadFile(path); len(b) != 0 { //nolint:gosec // test temp file
			t.Errorf("%s: nothing should be written, got %q", name, b)
		}
	}
}

// A record the encoders would reject must not reach the buffer, or it
// fails the flush and the good records batched with it are dropped.
func TestBatcherBadRecordDoesNotSinkBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "o.ndjson")
	s, err := Config{Sink: SinkFile, FilePath: path, Batch: BatchOptions{MaxRecords: 10}}.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, s, rec("a.good"))
	bad := rec("a.bad")
	bad.EndedAt = &timestamppb.Timestamp{Seconds: 1e12}
	if err := s.Write(context.Background(), bad); err == nil {
		t.Fatal("out-of-range timestamp should be rejected at Write")
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := readLines(t, path); len(got) != 1 {
		t.Fatalf("got %d records, want the good one", len(got))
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

func TestApplyDefaults(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Skip(err)
	}
	start := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	lookup := env(map[string]string{"ETLLOG_STARTED_AT": start.Format(time.RFC3339)})

	r := &etllogpb.JobRun{JobName: "a.b"}
	if err := ApplyDefaults(r, lookup); err != nil {
		t.Fatal(err)
	}
	if !r.GetStartedAt().AsTime().Equal(start) || r.GetExecutionEnvironment() != host {
		t.Fatalf("defaults not applied: %v", r)
	}

	// Values already set win.
	other := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r = &etllogpb.JobRun{StartedAt: timestamppb.New(other), ExecutionEnvironment: "Cloud Run"}
	if err := ApplyDefaults(r, lookup); err != nil {
		t.Fatal(err)
	}
	if !r.GetStartedAt().AsTime().Equal(other) || r.GetExecutionEnvironment() != "Cloud Run" {
		t.Fatalf("set values overwritten: %v", r)
	}

	// No env: started_at stays unset.
	r = &etllogpb.JobRun{}
	if err := ApplyDefaults(r, env(nil)); err != nil || r.GetStartedAt() != nil {
		t.Fatalf("got %v, %v", r, err)
	}

	if err := ApplyDefaults(&etllogpb.JobRun{}, env(map[string]string{"ETLLOG_STARTED_AT": "yesterday"})); err == nil ||
		!strings.Contains(err.Error(), "ETLLOG_STARTED_AT") {
		t.Fatalf("want bad ETLLOG_STARTED_AT error, got %v", err)
	}
}

func TestConfigFromEnvTimeout(t *testing.T) {
	base := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": "x"}
	c, err := ConfigFromEnv(env(base))
	if err != nil || c.Timeout != DefaultTimeout {
		t.Fatalf("default: got %v, %v", c.Timeout, err)
	}
	base["ETLLOG_TIMEOUT"] = "2m"
	if c, err = ConfigFromEnv(env(base)); err != nil || c.Timeout != 2*time.Minute {
		t.Fatalf("got %v, %v", c.Timeout, err)
	}
	for _, v := range []string{"0s", "-1s", "soon"} {
		base["ETLLOG_TIMEOUT"] = v
		if _, err := ConfigFromEnv(env(base)); err == nil {
			t.Errorf("%s: expected error", v)
		}
	}
}

func TestParseTime(t *testing.T) {
	got, err := ParseTime("-started-at", "2026-11-20T10:00:00.5+01:00")
	if err != nil || !got.AsTime().Equal(time.Date(2026, 11, 20, 9, 0, 0, 5e8, time.UTC)) {
		t.Fatalf("got %v, %v", got, err)
	}
	if _, err := ParseTime("-started-at", "2026-11-20 10:00"); err == nil ||
		!strings.Contains(err.Error(), `-started-at="2026-11-20 10:00"`) || !strings.Contains(err.Error(), "RFC 3339") {
		t.Fatalf("want error naming the source and format, got %v", err)
	}
}

func TestConfigFromEnvKeepsPasswordSpaces(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK": "kafka", "ETLLOG_KAFKA_BROKERS": "a:9092", "ETLLOG_KAFKA_TOPIC": "t", "ETLLOG_KAFKA_TLS": "true",
		"ETLLOG_KAFKA_SASL_MECHANISM": "plain", "ETLLOG_KAFKA_SASL_USERNAME": "u", "ETLLOG_KAFKA_SASL_PASSWORD": " p w ",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Kafka.SASLPassword != " p w " {
		t.Fatalf("password %q, want spaces kept", c.Kafka.SASLPassword)
	}
}
