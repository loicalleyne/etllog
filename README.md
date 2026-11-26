# etllog

Standardized logging for ETL jobs. Every job run produces one `JobRun` record, with the same schema everywhere, sent to a central destination:

- a **file** (NDJSON),
- a **Kafka** topic,
- a **BigQuery** table.

It comes in two forms:

- a **Go library** for Go pipelines;
- a **CLI** (`etllog`) for shell, Python, or any other script-based pipeline.

All configuration comes from environment variables ([12-factor](https://12factor.net/config)). No config file is needed.

## Install

```sh
go install github.com/loicalleyne/etllog/cmd/etllog@latest   # CLI
go get github.com/loicalleyne/etllog                          # library
```

## Quick start (CLI)

```sh
export ETLLOG_SINK=file
export ETLLOG_FILE_PATH=/var/log/etl/runs.ndjson

# At the start of the job: remember when it began.
export ETLLOG_STARTED_AT=$(etllog now)

# ... run the job ...

# At the end: write the record.
etllog -job-name sales.pg_to_bq.orders -status success \
  -source-type postgresql -source-uri public.orders \
  -dest-type bigquery -dest-uri myproject.sales.orders \
  -rows-affected 42000 -tag Control
```

Resulting line:

```json
{"jobName":"sales.pg_to_bq.orders","sourceType":"SYSTEM_TYPE_POSTGRESQL","sourceUri":"public.orders","destType":"SYSTEM_TYPE_BIGQUERY","destUri":"myproject.sales.orders","executionEnvironment":"etl-worker-3","startedAt":"2026-11-20T10:00:00Z","endedAt":"2026-11-20T10:05:12Z","status":"STATUS_SUCCESS","rowsAffected":"42000","tags":["Control"]}
```

A failing job in a shell script:

```sh
./load.sh || {
  rc=$?   # capture first: any later command overwrites $?
  etllog -job-name sales.pg_to_bq.orders -status error -message "load.sh exited $rc"
}
```

### Several records at once

`-stdin` reads NDJSON `JobRun` objects, one per line. Field names may be camelCase or snake_case, as in protojson. **Every line is validated before anything is written**, so bad input never produces a partial log.

```sh
etllog -stdin < runs.ndjson
```

### From Python

No package needed: pipe records to `-stdin`. Configuration comes from the same `ETLLOG_*` environment variables, which the subprocess inherits.

```python
import json, subprocess

def log_runs(*runs):  # dicts keyed by JobRun field names; enums as full names, e.g. "STATUS_SUCCESS"
    subprocess.run(["etllog", "-stdin"],
                   input="\n".join(json.dumps(r) for r in runs),
                   text=True, check=True)  # raises CalledProcessError if any record is invalid

log_runs({"job_name": "sales.orders", "status": "STATUS_SUCCESS", "rows_affected": 42000})
```

### Automatic fields

When a field is not given explicitly:

| Field                   | Default                           |
|-------------------------|-----------------------------------|
| `ended_at`              | now (CLI, flags and `-stdin`)     |
| `started_at`            | `$ETLLOG_STARTED_AT`, if set      |
| `execution_environment` | the machine's hostname            |

### Flags

| Flag | Meaning |
|------|---------|
| `-job-name` | **Required.** Lowercase dot-separated name, e.g. `sales.pg_to_bq.orders` (`[a-z0-9_-]` segments, max 128 bytes) |
| `-status` | **Required.** `success`, `error` (job crashed), `fail` (data rejected), `skip` |
| `-source-type`, `-dest-type` | `postgresql`, `kafka`, `gcs`, `snowflake`, `bigquery`, `file`, `s3` |
| `-source-uri`, `-dest-uri` | e.g. `public.orders`, `gs://bucket/path`, `project.dataset.table` |
| `-started-at`, `-ended-at` | RFC 3339 timestamps. `started_at` must not be after `ended_at`. |
| `-rows-affected`, `-bytes-moved` | Counts. They are omitted (NULL) unless passed, and must not be negative. |
| `-message` | Free text or JSON |
| `-tag` | Repeatable |
| `-service-account`, `-execution-environment` | Where and as whom the job ran |
| `-sink`, `-file-path` | Override `ETLLOG_SINK` / `ETLLOG_FILE_PATH` |
| `-stdin` | Read NDJSON records instead of record flags |

Run `etllog -h` for the full list.

`etllog now` prints the current time in RFC 3339 to stdout. Every other kind of output goes to stderr: stdout is reserved for command output.

**Exit status:** `0` ok, `1` the destination failed, `2` bad usage or invalid input.

The whole run is bounded by `ETLLOG_TIMEOUT`, so a destination that is down makes `etllog` fail rather than hang your pipeline. On SIGINT/SIGTERM it still flushes, within the same deadline. Keep `ETLLOG_BATCH_MAX_RETRIES` × backoff below the timeout, or retries will be cut short.

## Configuration

| Variable | Description |
|----------|-------------|
| `ETLLOG_SINK` | **Required.** `file`, `kafka` or `bigquery` |
| `ETLLOG_STARTED_AT` | Default `started_at` (RFC 3339) |
| `ETLLOG_TIMEOUT` | Maximum time for a whole CLI run, including retries and the final flush (default `30s`). When it passes, the CLI exits `1`. |
| **File** | |
| `ETLLOG_FILE_PATH` | File to append to. It is created if missing, but its directory must exist. |
| **Kafka** | |
| `ETLLOG_KAFKA_BROKERS` | Comma-separated `host:port` |
| `ETLLOG_KAFKA_TOPIC` | Topic |
| `ETLLOG_KAFKA_TLS` | `true` to connect over TLS (system CAs) |
| `ETLLOG_KAFKA_SASL_MECHANISM` | `plain`, `scram-sha-256` or `scram-sha-512`. `plain` requires `ETLLOG_KAFKA_TLS=true`, since it sends the password unencrypted. |
| `ETLLOG_KAFKA_SASL_USERNAME`, `ETLLOG_KAFKA_SASL_PASSWORD` | SASL credentials. The password is used exactly as given; other values have surrounding spaces trimmed. |
| **BigQuery** | |
| `ETLLOG_BIGQUERY_PROJECT`, `ETLLOG_BIGQUERY_DATASET`, `ETLLOG_BIGQUERY_TABLE` | Target table |
| **Batching and retries** (all optional) | |
| `ETLLOG_BATCH_MAX_RECORDS` | Flush after this many records |
| `ETLLOG_BATCH_MAX_BYTES` | Flush at this many encoded bytes |
| `ETLLOG_BATCH_FLUSH_INTERVAL` | Flush after this long, e.g. `5s` |
| `ETLLOG_BATCH_MAX_RETRIES` | Retry a failed write this many times (default `0`) |
| `ETLLOG_BATCH_RETRY_BACKOFF` | First retry delay, doubling each time (default `500ms`) |
| `ETLLOG_BATCH_RETRY_MAX_BACKOFF` | Maximum retry delay (default `30s`) |
| `ETLLOG_BATCH_FLUSH_TIMEOUT` | Maximum time for a flush started by the interval timer or by cancellation, retries included (default `30s`). While such a flush runs, `Write` calls wait, so this bounds how long a destination outage can block them. |

With no batch limits set, each record is sent immediately. Retries work with or without batching.

## Destinations

### File

The file holds one protojson object per line, appended. Each write is fsynced before it returns, so a successful write survives a machine crash. Concurrent writers never interleave lines (on a local disk; on NFS a single write is not guaranteed atomic). If a write fails partway, for example on a full disk, the partial line is ended so the next record still starts on its own line.

### Kafka

There is one message per record:
- the **value** is the record as protojson, the same format as the file sink;
- the **key** is `job_name`, so all runs of one job land, in order, on one partition.

`Write` returns once the brokers have acknowledged the messages. Connection and authentication errors appear on the first write.

### BigQuery

Rows are written with the [Storage Write API](https://cloud.google.com/bigquery/docs/write-api) default stream, so they are visible immediately. Credentials come from [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials), for example `GOOGLE_APPLICATION_CREDENTIALS`, `gcloud auth application-default login`, or the metadata server.

**Create the table first.** Its schema comes from the proto and is available as `etllog.BigQuerySchema()`:

| Column | Type |
|--------|------|
| `job_name`, `source_uri`, `dest_uri`, `service_account`, `execution_environment`, `message` | STRING |
| `source_type`, `dest_type`, `status` | STRING (enum name, e.g. `STATUS_FAIL`) |
| `started_at`, `ended_at` | TIMESTAMP |
| `rows_affected`, `bytes_moved` | INTEGER |
| `tags` | STRING, REPEATED |

All columns are NULLABLE. Unset values, including empty strings and unspecified enums, are written as NULL.

Large writes are split into requests under BigQuery's 10 MB limit and sent in order. If BigQuery rejects specific rows, the error is a `*etllog.WriteError` that names them (by index in the write) and says how many records before them were already stored. The rejected rows are dropped. With retries enabled, only the records not yet stored are sent again.

For Kafka, the client already retries temporary broker errors itself, so `ETLLOG_BATCH_MAX_RETRIES` applies only when the write ran out of time. Other Kafka errors, such as a message too large for the broker, are returned without a resend, so the records in the batch that did go through aren't duplicated.

> Delivery is at-least-once for Kafka and BigQuery: a retried write may produce a duplicate. Deduplicate on `job_name` + `started_at` + `ended_at` if needed.

## Library

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog"
	"github.com/loicalleyne/etllog/etllogpb"
)

func main() {
	ctx := context.Background()
	start := time.Now()

	cfg, err := etllog.ConfigFromEnv(os.LookupEnv)
	if err != nil {
		log.Fatal(err)
	}
	sink, err := cfg.Open(ctx) // wrapped in a Batcher if batching/retries are configured
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
		defer cancel()
		if err := sink.Close(closeCtx); err != nil { // flushes buffered records
			log.Print(err)
		}
	}()

	// ... run the job ...

	rec := &etllogpb.JobRun{
		JobName:      "sales.pg_to_bq.orders",
		Status:       etllogpb.Status_STATUS_SUCCESS,
		StartedAt:    timestamppb.New(start),
		EndedAt:      timestamppb.Now(),
		RowsAffected: proto.Int64(42000), // optional counts are pointers; nil = NULL
	}
	if err := etllog.ApplyDefaults(rec, os.LookupEnv); err != nil { // hostname, ETLLOG_STARTED_AT
		log.Fatal(err)
	}
	if err := sink.Write(ctx, rec); err != nil { // validates rec first
		log.Print(err)
	}
}
```

### Populating a `JobRun`

`etllogpb.JobRun` is the generated type from [`jobrun.proto`](proto/etllog/v1/jobrun.proto). Set the fields directly. Leave a field at its zero value to store it as NULL.

| Go field | Type | Notes |
|----------|------|-------|
| `JobName` | `string` | **Required.** Lowercase dot-separated, `[a-z0-9_-]` segments, max 128 bytes (`ValidateJobName`) |
| `Status` | `etllogpb.Status` | **Required.** `etllogpb.Status_STATUS_` + `SUCCESS`, `ERROR` (job crashed), `FAIL` (data rejected) or `SKIP` |
| `SourceType`, `DestType` | `etllogpb.SystemType` | `etllogpb.SystemType_SYSTEM_TYPE_` + `POSTGRESQL`, `KAFKA`, `GCS`, `SNOWFLAKE`, `BIGQUERY`, `FILE` or `S3`, e.g. `etllogpb.SystemType_SYSTEM_TYPE_GCS` |
| `SourceUri`, `DestUri` | `string` | e.g. `public.orders`, `gs://bucket/path`, `project.dataset.table` |
| `StartedAt`, `EndedAt` | `*timestamppb.Timestamp` | `timestamppb.New(t)` / `timestamppb.Now()`. `StartedAt` must not be after `EndedAt`. Unlike the CLI, the library does not default `EndedAt` to now. |
| `RowsAffected`, `BytesMoved` | `*int64` | `proto.Int64(n)`. nil is NULL, which is different from 0. Must not be negative. |
| `Message` | `string` | Free text or JSON |
| `Tags` | `[]string` | |
| `ServiceAccount`, `ExecutionEnvironment` | `string` | Who ran the job and where |

To turn strings from config or arguments into enums, use `etllog.ParseStatus("fail")` and `etllog.ParseSystemType("postgresql")`. For RFC 3339 strings, use `etllog.ParseTime(name, s)`. Call `etllog.ValidateRecord(rec)` to check a record early. `Write` runs the same checks itself.

### Configuring without environment variables

`Config` is a plain struct, so it can be built in code instead of with `ConfigFromEnv`. `Open` validates it the same way:

```go
cfg := etllog.Config{
	Sink:  etllog.SinkKafka,
	Kafka: etllog.KafkaConfig{Brokers: []string{"broker:9092"}, Topic: "etl-logs", TLS: true},
	Batch: etllog.BatchOptions{MaxRecords: 500, FlushInterval: 5 * time.Second},
}
sink, err := cfg.Open(ctx)
```

- `Timeout` is left at zero. Only `ConfigFromEnv` sets it to `DefaultTimeout`, and `Open` doesn't use it.
- Validation errors name the matching env var (for example `ETLLOG_FILE_PATH is required ...`).
- The library never calls `ApplyDefaults`, so it only runs if you call it. To take nothing from the environment, pass a lookup that finds nothing: `etllog.ApplyDefaults(rec, func(string) (string, bool) { return "", false })`. `execution_environment` still defaults to the hostname. Set it on the record to use a different value.

The main API:

- `Sink`: the interface every destination implements, `Write(ctx, recs...)` and `Close(ctx)`. `Write` checks every record with `ValidateRecord` first; if one is invalid, nothing is written. After `Close`, writes return `ErrClosed`.
- `NewFileSink`, `NewKafkaSink`, `NewBigQuerySink`: build a destination directly, without env config.
- `NewBatcher(ctx, sink, BatchOptions{...})`: adds batching (by count, bytes or interval) and retries to any sink. Cancelling `ctx` flushes and closes it. Without `OnError`, errors from background flushes are returned by `Close`: the first 10, plus a count of the rest.
- `ConfigFromEnv`, `Config.Open`: build the sink from the environment, or from a `Config` built in code.
- `ApplyDefaults`, `ValidateRecord`, `ValidateJobName`, `ParseStatus`, `ParseSystemType`, `ParseTime`: helpers for building records.
- `BigQuerySchema`: the table schema for the BigQuery sink.

## Schema

The schema is defined once, in [`proto/etllog/v1/jobrun.proto`](proto/etllog/v1/jobrun.proto). Go types are generated into `etllogpb/`. Other languages can generate their own types from the same file to produce compatible records, or use the CLI.

## Development

```sh
make            # list targets
make build
make test       # PKG=./<pkg>/... to narrow
make check      # gofumpt check, buf lint, golangci-lint, tests: run before committing
make proto      # after editing the .proto: lint + regenerate etllogpb/
make test-live  # live BigQuery test; fails unless ETLLOG_TEST_BIGQUERY_PROJECT / _DATASET are set
                # ETLLOG_TEST_KEEP_TABLE=1 keeps its table (name is logged) instead of deleting it
```

Unit tests need no external services. Kafka tests run against an in-process fake cluster (`kfake`). See [AGENTS.md](AGENTS.md) for conventions.

## License

MIT. See [LICENSE](LICENSE).
