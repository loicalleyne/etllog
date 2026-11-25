package etllog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog/etllogpb"
)

// BigQueryConfig configures a BigQuerySink. Credentials come from Google
// Application Default Credentials (GOOGLE_APPLICATION_CREDENTIALS, gcloud
// login or the metadata server).
type BigQueryConfig struct {
	Project string
	Dataset string
	Table   string
}

// Validate checks that the table is fully specified.
func (c BigQueryConfig) Validate() error {
	var errs []error
	for _, f := range []struct{ env, v string }{
		{EnvBigQueryProject, c.Project}, {EnvBigQueryDataset, c.Dataset}, {EnvBigQueryTable, c.Table},
	} {
		if f.v == "" {
			errs = append(errs, fmt.Errorf("%s is required for the bigquery sink", f.env))
		}
	}
	return errors.Join(errs...)
}

// FailedRecord is one record a destination rejected.
type FailedRecord struct {
	Index  int // position in the Write call
	Record *etllogpb.JobRun
	Reason string
}

// WriteError reports a Write that was only partly applied. The first
// Written records were stored; of the rest, those in Failed were rejected
// individually and the others were not written and can be resent. (A
// BigQuery request with any bad row appends nothing, and the BigQuery sink
// splits large writes into several requests, hence Written.)
type WriteError struct {
	Failed  []FailedRecord
	Written int
	Err     error // request-level error, if any
}

func (e *WriteError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "etllog: %d record(s) rejected", len(e.Failed))
	if e.Written > 0 {
		fmt.Fprintf(&b, " (%d written before them)", e.Written)
	}
	for _, f := range e.Failed {
		fmt.Fprintf(&b, "; record %d (%s): %s", f.Index, f.Record.GetJobName(), f.Reason)
	}
	if e.Err != nil {
		fmt.Fprintf(&b, ": %v", e.Err)
	}
	return b.String()
}

func (e *WriteError) Unwrap() error { return e.Err }

// The BigQuery row layout, derived from the JobRun proto: enums become their
// value names (STRING), Timestamps become microseconds since epoch
// (TIMESTAMP), everything else keeps its type. Every column is NULLABLE;
// empty strings, UNSPECIFIED enums and unset optionals are written as NULL.
var (
	rowDescOnce sync.Once
	rowDesc     protoreflect.MessageDescriptor
	rowDescErr  error
	tsName      = (&timestamppb.Timestamp{}).ProtoReflect().Descriptor().FullName()
)

func bqRowDescriptor() (protoreflect.MessageDescriptor, error) {
	rowDescOnce.Do(func() {
		src := (&etllogpb.JobRun{}).ProtoReflect().Descriptor()
		msg := &descriptorpb.DescriptorProto{Name: proto.String("JobRunRow")}
		for i := range src.Fields().Len() {
			f := src.Fields().Get(i)
			typ, _, err := bqColumn(f)
			if err != nil {
				rowDescErr = err
				return
			}
			label := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
			if f.IsList() {
				label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
			}
			msg.Field = append(msg.Field, &descriptorpb.FieldDescriptorProto{
				Name: proto.String(string(f.Name())), Number: proto.Int32(int32(f.Number())),
				Type: typ.Enum(), Label: label.Enum(),
			})
		}
		fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name: proto.String("etllog_bq_row.proto"), Package: proto.String("etllog.bq"),
			Syntax: proto.String("proto2"), MessageType: []*descriptorpb.DescriptorProto{msg},
		}, nil)
		if err != nil {
			rowDescErr = err
			return
		}
		rowDesc = fd.Messages().Get(0)
	})
	return rowDesc, rowDescErr
}

// bqColumn is the one mapping from a JobRun field to its encoded row type
// and its table column type, used by both the writer and BigQuerySchema.
func bqColumn(f protoreflect.FieldDescriptor) (descriptorpb.FieldDescriptorProto_Type, bigquery.FieldType, error) {
	switch f.Kind() {
	case protoreflect.StringKind, protoreflect.EnumKind:
		return descriptorpb.FieldDescriptorProto_TYPE_STRING, bigquery.StringFieldType, nil
	case protoreflect.Int64Kind:
		return descriptorpb.FieldDescriptorProto_TYPE_INT64, bigquery.IntegerFieldType, nil
	case protoreflect.MessageKind:
		if f.Message().FullName() == tsName {
			return descriptorpb.FieldDescriptorProto_TYPE_INT64, bigquery.TimestampFieldType, nil
		}
	default:
	}
	// Fails loudly (and in TestBigQuerySchemaFromProto) when the schema gains
	// a field type this mapping doesn't cover yet.
	return 0, "", fmt.Errorf("etllog: bigquery: no column mapping for field %s (%s)", f.Name(), f.Kind())
}

// BigQuerySchema returns the table schema the BigQuery sink writes to,
// for creating the table (e.g. bigquery.Table.Create or bq mk). It panics
// if the JobRun proto has a field type with no mapping, which
// TestBigQuerySchemaFromProto catches before release.
func BigQuerySchema() bigquery.Schema {
	src := (&etllogpb.JobRun{}).ProtoReflect().Descriptor()
	var s bigquery.Schema
	for i := range src.Fields().Len() {
		f := src.Fields().Get(i)
		_, typ, err := bqColumn(f)
		if err != nil {
			panic(err)
		}
		s = append(s, &bigquery.FieldSchema{Name: string(f.Name()), Type: typ, Repeated: f.IsList()})
	}
	return s
}

func encodeBQRow(desc protoreflect.MessageDescriptor, r *etllogpb.JobRun) ([]byte, error) {
	src := r.ProtoReflect()
	row := dynamicpb.NewMessage(desc)
	var err error
	src.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		out := desc.Fields().ByNumber(f.Number())
		switch {
		case f.IsList():
			l := row.Mutable(out).List()
			for i := range v.List().Len() {
				l.Append(v.List().Get(i))
			}
		case f.Kind() == protoreflect.EnumKind:
			ev := f.Enum().Values().ByNumber(v.Enum())
			if ev == nil {
				err = fmt.Errorf("field %s: unknown enum value %d", f.Name(), v.Enum())
				return false
			}
			if v.Enum() != 0 {
				row.Set(out, protoreflect.ValueOfString(string(ev.Name())))
			}
		case f.Kind() == protoreflect.MessageKind: // Timestamp
			ts, _ := v.Message().Interface().(*timestamppb.Timestamp)
			if err = ts.CheckValid(); err != nil {
				err = fmt.Errorf("field %s: %w", f.Name(), err)
				return false
			}
			row.Set(out, protoreflect.ValueOfInt64(ts.AsTime().UnixMicro()))
		default:
			row.Set(out, v)
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return proto.Marshal(row)
}

// appender is the part of the Storage Write API the sink uses; tests fake it.
type appender interface {
	appendRows(ctx context.Context, rows [][]byte) ([]*storagepb.RowError, error)
	close() error
}

type managedAppender struct {
	client *managedwriter.Client
	stream *managedwriter.ManagedStream
}

func (a *managedAppender) appendRows(ctx context.Context, rows [][]byte) ([]*storagepb.RowError, error) {
	res, err := a.stream.AppendRows(ctx, rows)
	if err != nil {
		return nil, err
	}
	resp, err := res.FullResponse(ctx)
	return resp.GetRowErrors(), err
}

func (a *managedAppender) close() error {
	return errors.Join(streamCloseErr(a.stream.Close()), a.client.Close())
}

// streamCloseErr drops the io.EOF that ManagedStream.Close returns after a
// normal close (managedwriter marks a closed stream's error as io.EOF).
func streamCloseErr(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// BigQuerySink appends records to a table through the Storage Write API
// default stream (at-least-once, rows visible immediately). Create the
// table first with BigQuerySchema.
type BigQuerySink struct {
	app     appender
	rowDesc protoreflect.MessageDescriptor
	mu      sync.Mutex
	closed  bool
}

// NewBigQuerySink connects to BigQuery using Application Default Credentials.
// ctx bounds only the setup: the client keeps its own context, so the sink
// still works (and a Batcher can still flush into it) after ctx is cancelled.
// Each Write is bounded by its own ctx; Close releases the connection.
func NewBigQuerySink(ctx context.Context, c BigQueryConfig) (*BigQuerySink, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("etllog: bigquery sink: %w", err)
	}
	desc, err := bqRowDescriptor()
	if err != nil {
		return nil, err
	}
	// managedwriter ties the client and stream lifetimes to the ctx they are
	// created with, so detach from cancellation here.
	life := context.WithoutCancel(ctx)
	client, err := managedwriter.NewClient(life, c.Project)
	if err != nil {
		return nil, fmt.Errorf("etllog: bigquery sink: %w", err)
	}
	stream, err := client.NewManagedStream(life,
		managedwriter.WithDestinationTable(managedwriter.TableParentFromParts(c.Project, c.Dataset, c.Table)),
		managedwriter.WithType(managedwriter.DefaultStream),
		managedwriter.WithSchemaDescriptor(protodesc.ToDescriptorProto(desc)),
		managedwriter.EnableWriteRetries(true),
	)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("etllog: bigquery sink: open stream: %w", err)
	}
	return &BigQuerySink{app: &managedAppender{client: client, stream: stream}, rowDesc: desc}, nil
}

// maxBQRequestBytes keeps each append under the Storage Write API's 10 MB
// request limit, leaving room for the request's own overhead.
const maxBQRequestBytes = 9 << 20

// Write appends recs, split into requests under BigQuery's size limit and
// sent in order. If BigQuery rejects rows in a request, that request is not
// appended (earlier ones are), and the error is a *WriteError naming the
// rejected rows by their index in recs; the caller resends the rest.
func (s *BigQuerySink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateAll(recs); err != nil {
		return err
	}
	rows := make([][]byte, len(recs))
	for i, r := range recs {
		b, err := encodeBQRow(s.rowDesc, r)
		if err != nil {
			return fmt.Errorf("etllog: encode record %d: %w", i, err)
		}
		rows[i] = b
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	for start := 0; start < len(rows); {
		end, size := start, 0
		for end < len(rows) && (end == start || size+len(rows[end]) <= maxBQRequestBytes) {
			size += len(rows[end])
			end++
		}
		if err := s.appendChunk(ctx, recs, rows, start, end); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (s *BigQuerySink) appendChunk(ctx context.Context, recs []*etllogpb.JobRun, rows [][]byte, start, end int) error {
	rowErrs, err := s.app.appendRows(ctx, rows[start:end])
	if len(rowErrs) > 0 {
		we := &WriteError{Written: start, Err: err}
		for _, re := range rowErrs {
			i := start + int(re.GetIndex())
			if i < start || i >= end {
				continue
			}
			we.Failed = append(we.Failed, FailedRecord{Index: i, Record: recs[i], Reason: re.GetMessage()})
		}
		return we
	}
	if err != nil {
		permanent := !bqRetryable(err)
		err = fmt.Errorf("etllog: bigquery append: %w", err)
		if permanent {
			err = permanentError{err}
		}
		if start > 0 { // earlier requests are in: a resend must skip them
			return &WriteError{Written: start, Err: err}
		}
		return err
	}
	return nil
}

// bqRetryable reports false for errors a resend can't fix: a wrong table
// name, missing permissions, bad credentials or a schema mismatch. Retrying
// those would only make the caller wait out its timeout.
func bqRetryable(err error) bool {
	switch status.Code(err) {
	case codes.NotFound, codes.PermissionDenied, codes.InvalidArgument, codes.Unauthenticated:
		return false
	default:
		return true
	}
}

// Close closes the stream and client. Writes are synchronous, so there is
// nothing left to flush.
func (s *BigQuerySink) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.app.close()
}
