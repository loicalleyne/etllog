package etllog

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog/etllogpb"
)

var _ Sink = (*BigQuerySink)(nil)

func TestBigQuerySchemaFromProto(t *testing.T) {
	got := map[string]*bigquery.FieldSchema{}
	for _, f := range BigQuerySchema() {
		got[f.Name] = f
	}
	for name, want := range map[string]struct {
		typ      bigquery.FieldType
		repeated bool
	}{
		"job_name":      {bigquery.StringFieldType, false},
		"source_type":   {bigquery.StringFieldType, false},
		"status":        {bigquery.StringFieldType, false},
		"started_at":    {bigquery.TimestampFieldType, false},
		"ended_at":      {bigquery.TimestampFieldType, false},
		"rows_affected": {bigquery.IntegerFieldType, false},
		"tags":          {bigquery.StringFieldType, true},
	} {
		f := got[name]
		if f == nil {
			t.Errorf("missing column %s", name)
			continue
		}
		if f.Type != want.typ || f.Repeated != want.repeated || f.Required {
			t.Errorf("%s: got %s repeated=%v required=%v", name, f.Type, f.Repeated, f.Required)
		}
	}
	if n := (&etllogpb.JobRun{}).ProtoReflect().Descriptor().Fields().Len(); len(got) != n {
		t.Errorf("got %d columns, want one per proto field (%d)", len(got), n)
	}
}

// decodeRow parses an encoded row back using the sink's own row descriptor.
func decodeRow(t *testing.T, s *BigQuerySink, b []byte) protoreflect.Message {
	t.Helper()
	m := dynamicpb.NewMessage(s.rowDesc)
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	return m
}

type fakeAppender struct {
	rows      [][]byte
	rowErrors []*storagepb.RowError
	err       error
	closed    bool
}

func (f *fakeAppender) appendRows(_ context.Context, rows [][]byte) ([]*storagepb.RowError, error) {
	if f.err != nil || len(f.rowErrors) > 0 {
		return f.rowErrors, f.err
	}
	f.rows = append(f.rows, rows...)
	return nil, nil
}

func (f *fakeAppender) close() error { f.closed = true; return nil }

func newTestBQSink(t *testing.T, fa *fakeAppender) *BigQuerySink {
	t.Helper()
	desc, err := bqRowDescriptor()
	if err != nil {
		t.Fatal(err)
	}
	return &BigQuerySink{app: fa, rowDesc: desc}
}

func TestBigQuerySinkEncodesRows(t *testing.T) {
	fa := &fakeAppender{}
	s := newTestBQSink(t, fa)
	start := time.Date(2026, 11, 20, 10, 0, 0, 123456789, time.UTC)
	rows := int64(42)
	full := &etllogpb.JobRun{
		JobName: "sales.pg_to_bq.orders", Status: etllogpb.Status_STATUS_FAIL,
		SourceType: etllogpb.SystemType_SYSTEM_TYPE_POSTGRESQL, SourceUri: "public.orders",
		StartedAt: timestamppb.New(start), RowsAffected: &rows, Tags: []string{"Control", "Direct"},
	}
	if err := s.Write(context.Background(), full, rec("a.minimal")); err != nil {
		t.Fatal(err)
	}
	if len(fa.rows) != 2 {
		t.Fatalf("got %d rows", len(fa.rows))
	}
	m := decodeRow(t, s, fa.rows[0])
	field := func(name string) protoreflect.FieldDescriptor {
		return s.rowDesc.Fields().ByName(protoreflect.Name(name))
	}
	get := func(name string) protoreflect.Value { return m.Get(field(name)) }
	if get("job_name").String() != "sales.pg_to_bq.orders" || get("status").String() != "STATUS_FAIL" ||
		get("source_type").String() != "SYSTEM_TYPE_POSTGRESQL" || get("source_uri").String() != "public.orders" {
		t.Errorf("scalar/enum fields wrong: %v", m)
	}
	if got := get("started_at").Int(); got != start.UnixMicro() {
		t.Errorf("started_at = %d, want %d micros", got, start.UnixMicro())
	}
	if get("rows_affected").Int() != 42 {
		t.Error("rows_affected wrong")
	}
	if l := get("tags").List(); l.Len() != 2 || l.Get(1).String() != "Direct" {
		t.Error("tags wrong")
	}

	// Unset optional, timestamp and message fields must be NULL, not 0 / epoch / "".
	m = decodeRow(t, s, fa.rows[1])
	for _, name := range []string{"rows_affected", "bytes_moved", "started_at", "ended_at", "source_type", "dest_type", "source_uri", "message"} {
		if m.Has(field(name)) {
			t.Errorf("%s should be NULL in a minimal record", name)
		}
	}
}

func TestBigQuerySinkRowErrors(t *testing.T) {
	fa := &fakeAppender{
		rowErrors: []*storagepb.RowError{{Index: 1, Message: "bad value"}},
		err:       errors.New("invalid argument"),
	}
	s := newTestBQSink(t, fa)
	err := s.Write(context.Background(), rec("a.ok"), rec("a.bad"))
	var we *WriteError
	if !errors.As(err, &we) {
		t.Fatalf("got %v, want *WriteError", err)
	}
	if len(we.Failed) != 1 || we.Failed[0].Index != 1 || we.Failed[0].Record.GetJobName() != "a.bad" || !strings.Contains(we.Error(), "bad value") {
		t.Fatalf("unexpected WriteError: %+v", we)
	}
}

func TestBigQuerySinkRowErrorsWithoutTopLevelError(t *testing.T) {
	fa := &fakeAppender{rowErrors: []*storagepb.RowError{{Index: 0, Message: "bad"}}}
	s := newTestBQSink(t, fa)
	var we *WriteError
	if err := s.Write(context.Background(), rec("a.bad")); !errors.As(err, &we) {
		t.Fatalf("row errors alone must fail the write, got %v", err)
	}
}

func TestBigQuerySinkRequestError(t *testing.T) {
	boom := errors.New("unavailable")
	s := newTestBQSink(t, &fakeAppender{err: boom})
	if err := s.Write(context.Background(), rec("a.b")); !errors.Is(err, boom) {
		t.Fatalf("got %v, want boom", err)
	}
}

func TestBigQuerySinkClose(t *testing.T) {
	fa := &fakeAppender{}
	s := newTestBQSink(t, fa)
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !fa.closed {
		t.Error("appender not closed")
	}
	if err := s.Write(context.Background(), rec("a.b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestConfigFromEnvBigQuery(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK": "bigquery", "ETLLOG_BIGQUERY_PROJECT": "p", "ETLLOG_BIGQUERY_DATASET": "d", "ETLLOG_BIGQUERY_TABLE": "t",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.BigQuery != (BigQueryConfig{Project: "p", Dataset: "d", Table: "t"}) {
		t.Fatalf("got %+v", c.BigQuery)
	}
	_, err = ConfigFromEnv(env(map[string]string{"ETLLOG_SINK": "bigquery", "ETLLOG_BIGQUERY_PROJECT": "p"}))
	if err == nil || !strings.Contains(err.Error(), "ETLLOG_BIGQUERY_DATASET") || !strings.Contains(err.Error(), "ETLLOG_BIGQUERY_TABLE") {
		t.Fatalf("expected missing dataset and table, got %v", err)
	}
}
