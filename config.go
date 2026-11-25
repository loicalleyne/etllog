package etllog

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog/etllogpb"
)

// Environment variables read by ConfigFromEnv.
const (
	EnvSink               = "ETLLOG_SINK"                 // file | kafka | bigquery
	EnvFilePath           = "ETLLOG_FILE_PATH"            // file sink: path to append to
	EnvBatchMaxRecords    = "ETLLOG_BATCH_MAX_RECORDS"    // integer >= 0
	EnvBatchMaxBytes      = "ETLLOG_BATCH_MAX_BYTES"      // integer >= 0
	EnvBatchFlushInterval = "ETLLOG_BATCH_FLUSH_INTERVAL" // Go duration, e.g. 5s

	EnvBatchMaxRetries      = "ETLLOG_BATCH_MAX_RETRIES"       // integer >= 0, retries after the first attempt
	EnvBatchRetryBackoff    = "ETLLOG_BATCH_RETRY_BACKOFF"     // Go duration, first retry delay (default 500ms)
	EnvBatchRetryMaxBackoff = "ETLLOG_BATCH_RETRY_MAX_BACKOFF" // Go duration, delay cap (default 30s)
	EnvBatchFlushTimeout    = "ETLLOG_BATCH_FLUSH_TIMEOUT"     // Go duration, bounds a background flush (default 30s)

	EnvKafkaBrokers       = "ETLLOG_KAFKA_BROKERS"        // comma-separated host:port
	EnvKafkaTopic         = "ETLLOG_KAFKA_TOPIC"          // topic to produce to
	EnvKafkaTLS           = "ETLLOG_KAFKA_TLS"            // true to dial over TLS
	EnvKafkaSASLMechanism = "ETLLOG_KAFKA_SASL_MECHANISM" // plain | scram-sha-256 | scram-sha-512
	EnvKafkaSASLUsername  = "ETLLOG_KAFKA_SASL_USERNAME"
	EnvKafkaSASLPassword  = "ETLLOG_KAFKA_SASL_PASSWORD" //nolint:gosec // env var name, not a credential

	EnvTimeout   = "ETLLOG_TIMEOUT"    // Go duration > 0, bounds a whole CLI run (default 30s)
	EnvStartedAt = "ETLLOG_STARTED_AT" // RFC 3339; default started_at, see ApplyDefaults

	EnvBigQueryProject = "ETLLOG_BIGQUERY_PROJECT"
	EnvBigQueryDataset = "ETLLOG_BIGQUERY_DATASET"
	EnvBigQueryTable   = "ETLLOG_BIGQUERY_TABLE"
)

// Sink names accepted in ETLLOG_SINK.
const (
	SinkFile     = "file"
	SinkKafka    = "kafka"
	SinkBigQuery = "bigquery"
)

// Config selects and configures a sink. Build it with ConfigFromEnv and
// override fields (e.g. from CLI flags), or fill it in directly; either way,
// Open validates it first. Validation errors name the matching env vars.
type Config struct {
	Sink     string
	FilePath string
	Kafka    KafkaConfig
	BigQuery BigQueryConfig
	// Timeout bounds a whole CLI run: writing, flushing and closing.
	// ConfigFromEnv defaults it to DefaultTimeout. Open ignores it.
	Timeout time.Duration
	Batch   BatchOptions
}

// ConfigFromEnv reads configuration with lookup, normally os.LookupEnv.
func ConfigFromEnv(lookup func(string) (string, bool)) (Config, error) {
	raw := func(k string) string { v, _ := lookup(k); return v }
	get := func(k string) string { return strings.TrimSpace(raw(k)) }
	c := Config{Sink: get(EnvSink), FilePath: get(EnvFilePath)}
	var errs []error
	intVar := func(k string, dst *int) {
		v := get(k)
		if v == "" {
			return
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			errs = append(errs, fmt.Errorf("%s=%q: want a non-negative integer", k, v))
			return
		}
		*dst = n
	}
	c.Kafka = KafkaConfig{
		Topic:         get(EnvKafkaTopic),
		SASLMechanism: strings.ToLower(get(EnvKafkaSASLMechanism)),
		SASLUsername:  get(EnvKafkaSASLUsername),
		SASLPassword:  raw(EnvKafkaSASLPassword), // spaces may be part of it
	}
	c.BigQuery = BigQueryConfig{Project: get(EnvBigQueryProject), Dataset: get(EnvBigQueryDataset), Table: get(EnvBigQueryTable)}
	for b := range strings.SplitSeq(get(EnvKafkaBrokers), ",") {
		if b = strings.TrimSpace(b); b != "" {
			c.Kafka.Brokers = append(c.Kafka.Brokers, b)
		}
	}
	if v := get(EnvKafkaTLS); v != "" {
		tlsOn, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s=%q: want true or false", EnvKafkaTLS, v))
		}
		c.Kafka.TLS = tlsOn
	}
	intVar(EnvBatchMaxRecords, &c.Batch.MaxRecords)
	intVar(EnvBatchMaxBytes, &c.Batch.MaxBytes)
	intVar(EnvBatchMaxRetries, &c.Batch.MaxRetries)
	durVar := func(name string, dst *time.Duration) {
		if v := get(name); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				errs = append(errs, fmt.Errorf("%s=%q: want a non-negative duration such as 5s", name, v))
			}
			*dst = d
		}
	}
	c.Timeout = DefaultTimeout
	if v := get(EnvTimeout); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s=%q: want a positive duration such as 30s", EnvTimeout, v))
		}
		c.Timeout = d
	}
	durVar(EnvBatchFlushInterval, &c.Batch.FlushInterval)
	durVar(EnvBatchRetryBackoff, &c.Batch.RetryBackoff)
	durVar(EnvBatchRetryMaxBackoff, &c.Batch.RetryMaxBackoff)
	durVar(EnvBatchFlushTimeout, &c.Batch.FlushTimeout)
	errs = append(errs, c.Validate())
	if err := errors.Join(errs...); err != nil {
		return Config{}, fmt.Errorf("etllog: config: %w", err)
	}
	return c, nil
}

// Validate checks that the sink is known and has the settings it needs.
func (c Config) Validate() error {
	switch c.Sink {
	case "":
		return fmt.Errorf("%s is not set: want %s, %s or %s", EnvSink, SinkFile, SinkKafka, SinkBigQuery)
	case SinkFile:
		if c.FilePath == "" {
			return fmt.Errorf("%s is required when %s=%s", EnvFilePath, EnvSink, SinkFile)
		}
	case SinkKafka:
		if err := c.Kafka.Validate(); err != nil {
			return err
		}
	case SinkBigQuery:
		if err := c.BigQuery.Validate(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%s=%q: want %s, %s or %s", EnvSink, c.Sink, SinkFile, SinkKafka, SinkBigQuery)
	}
	if c.Batch.MaxRecords < 0 || c.Batch.MaxBytes < 0 || c.Batch.FlushInterval < 0 ||
		c.Batch.MaxRetries < 0 || c.Batch.RetryBackoff < 0 || c.Batch.RetryMaxBackoff < 0 || c.Batch.FlushTimeout < 0 {
		return errors.New("batch limits and retry settings must not be negative")
	}
	return nil
}

// Open builds the configured sink, wrapped in a Batcher when any batch
// limit or retries are set. ctx is passed to NewBatcher: cancelling it flushes and
// closes the sink.
func (c Config) Open(ctx context.Context) (Sink, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("etllog: config: %w", err)
	}
	var s Sink
	switch c.Sink {
	case SinkFile:
		fs, err := NewFileSink(c.FilePath)
		if err != nil {
			return nil, err
		}
		s = fs
	case SinkKafka:
		ks, err := NewKafkaSink(c.Kafka)
		if err != nil {
			return nil, err
		}
		s = ks
	case SinkBigQuery:
		bs, err := NewBigQuerySink(ctx, c.BigQuery)
		if err != nil {
			return nil, err
		}
		s = bs
	}
	if c.Batch.unbatched() && c.Batch.MaxRetries == 0 {
		return s, nil
	}
	return NewBatcher(ctx, s, c.Batch), nil
}

// DefaultTimeout is Config.Timeout when ETLLOG_TIMEOUT is unset.
const DefaultTimeout = 30 * time.Second

// ApplyDefaults fills fields the caller left empty:
//   - started_at from ETLLOG_STARTED_AT (RFC 3339), so a script can record
//     its start with `export ETLLOG_STARTED_AT=$(etllog now)`;
//   - execution_environment with the machine's hostname.
//
// Fields already set are never changed. lookup is usually os.LookupEnv; pass
// one that always returns false to read nothing from the environment. The
// hostname default doesn't use lookup: set ExecutionEnvironment to override it.
// Sinks and Config.Open never call ApplyDefaults; callers must do it.
func ApplyDefaults(r *etllogpb.JobRun, lookup func(string) (string, bool)) error {
	if r.GetStartedAt() == nil {
		if v, ok := lookup(EnvStartedAt); ok && v != "" {
			t, err := ParseTime(EnvStartedAt, v)
			if err != nil {
				return err
			}
			r.StartedAt = t
		}
	}
	if r.GetExecutionEnvironment() == "" {
		if h, err := os.Hostname(); err == nil {
			r.ExecutionEnvironment = h
		}
	}
	return nil
}

// ParseTime parses an RFC 3339 time, as used by the CLI flags and
// ETLLOG_STARTED_AT. name (a flag or env var) is quoted in the error.
func ParseTime(name, v string) (*timestamppb.Timestamp, error) {
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return nil, fmt.Errorf("etllog: %s=%q: want RFC 3339, e.g. 2026-11-20T10:00:00Z", name, v)
	}
	return timestamppb.New(t), nil
}

// ParseStatus accepts "success" or "STATUS_SUCCESS", in any case.
func ParseStatus(s string) (etllogpb.Status, error) {
	v, err := parseEnum(s, "STATUS_", etllogpb.Status_value)
	return etllogpb.Status(v), err
}

// ParseSystemType accepts "postgresql" or "SYSTEM_TYPE_POSTGRESQL", in any case.
func ParseSystemType(s string) (etllogpb.SystemType, error) {
	v, err := parseEnum(s, "SYSTEM_TYPE_", etllogpb.SystemType_value)
	return etllogpb.SystemType(v), err
}

func parseEnum(s, prefix string, values map[string]int32) (int32, error) {
	name := strings.ToUpper(strings.TrimSpace(s))
	if !strings.HasPrefix(name, prefix) {
		name = prefix + name
	}
	v, ok := values[name]
	if !ok || v == 0 {
		var valid []string
		for k, n := range values {
			if n != 0 {
				valid = append(valid, strings.ToLower(strings.TrimPrefix(k, prefix)))
			}
		}
		return 0, fmt.Errorf("etllog: unknown value %q, want one of %s", s, strings.Join(slices.Sorted(slices.Values(valid)), ", "))
	}
	return v, nil
}

// ValidateRecord checks the fields every record must have: a valid
// job_name and a status. rows_affected and bytes_moved, when set, must not
// be negative, and started_at must not be after ended_at when both are set.
// Enum fields must hold a defined value, and timestamps must be valid
// (years 1 to 9999).
func ValidateRecord(r *etllogpb.JobRun) error {
	if r == nil {
		return errors.New("etllog: record is nil")
	}
	if err := ValidateJobName(r.GetJobName()); err != nil {
		return err
	}
	if r.GetStatus() == etllogpb.Status_STATUS_UNSPECIFIED {
		return errors.New("etllog: status is required")
	}
	if r.RowsAffected != nil && r.GetRowsAffected() < 0 {
		return fmt.Errorf("etllog: rows_affected is %d: must not be negative", r.GetRowsAffected())
	}
	if r.BytesMoved != nil && r.GetBytesMoved() < 0 {
		return fmt.Errorf("etllog: bytes_moved is %d: must not be negative", r.GetBytesMoved())
	}
	// Values the encoders reject must fail here, before a Batcher buffers
	// them: otherwise one bad record fails (and drops) its whole batch.
	for _, e := range []struct {
		name string
		v    protoreflect.Enum
	}{{"status", r.GetStatus()}, {"source_type", r.GetSourceType()}, {"dest_type", r.GetDestType()}} {
		if e.v.Descriptor().Values().ByNumber(e.v.Number()) == nil {
			return fmt.Errorf("etllog: %s: unknown enum value %d", e.name, e.v.Number())
		}
	}
	for _, t := range []struct {
		name string
		ts   *timestamppb.Timestamp
	}{{"started_at", r.GetStartedAt()}, {"ended_at", r.GetEndedAt()}} {
		if t.ts != nil {
			if err := t.ts.CheckValid(); err != nil {
				return fmt.Errorf("etllog: %s: %w", t.name, err)
			}
		}
	}
	if s, e := r.GetStartedAt(), r.GetEndedAt(); s != nil && e != nil && s.AsTime().After(e.AsTime()) {
		return fmt.Errorf("etllog: started_at %s is after ended_at %s",
			s.AsTime().Format(time.RFC3339Nano), e.AsTime().Format(time.RFC3339Nano))
	}
	return nil
}
