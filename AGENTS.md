# AGENTS.md — etllog

Go module `github.com/loicalleyne/etllog` (Go 1.27.3, see `go.mod`).

## Charter
etllog standardizes how ETL jobs log to a central location. It ships as two things:
1. **A Go library** that other projects import.
2. **A standalone CLI** that script-based ETL pipelines (shell, Python, etc.) call to emit log records.

Requirements:
- **Common schema in protobuf.** The `.proto` definition is the single source of truth for the log record. The library, the CLI and every destination use the generated types. Don't define parallel Go structs for the record.
- **Destinations (sinks):** a BigQuery table, a Kafka topic, or a file.
- **Batching:** optional, and flushed when any of these limits is hit: record **count**, time **period**, or **byte size**. Unbatched mode sends each record immediately.
- **12-factor:** all configuration comes from environment variables. CLI flags may override env vars but must not be required. There are no config files the app needs to run and no hard-coded endpoints or credentials. Write diagnostics to stderr; stdout is reserved for CLI output.

## Status
The project is at the scaffolding stage: `go.mod`, the `Makefile`, the proto schema (`proto/etllog/v1/jobrun.proto` → `etllogpb/`) `ValidateJobName`, the `Sink` interface (`sink.go`) and the NDJSON `FileSink` (`filesink.go`) and the `Batcher` wrapper (`batch.go`), env config (`config.go`, `ETLLOG_*` vars), the CLI (`cmd/etllog`), the Kafka sink (`kafkasink.go`, franz-go) and the BigQuery sink (`bqsink.go`, Storage Write API default stream) exist. It's a git repo (branch `main`); there's no CI. Lint config is `.golangci.yml` (golangci-lint v2). Keep this file in sync as those are added.

## Build / test / check
Use the `Makefile` targets from the module root rather than calling the tools directly. When you add a new step, add a target for it as well, with a `## description` comment so that it appears in `make help`. Running `make` with no target lists all targets.
- While iterating: `make build` and `make test PKG=./<pkg>/...` for the package you touched (`PKG` defaults to `./...`).
- Format: `make fmt`, which runs **gofumpt**, not gofmt. gofumpt is stricter, so code that passes gofmt can still fail `make fmt-check`.
- Before finishing: `make check`, which runs `fmt-check`, `proto-lint` (buf lint), `lint` (golangci-lint) and `test`. When a lint finding is a false positive, use a targeted `//nolint:<linter> // reason` rather than disabling the linter globally.
- After changing imports: `make tidy`.
- After editing a `.proto` file (under `proto/etllog/v1/`): run `make proto`, which runs `buf lint` then `buf generate` into `etllogpb/`, and commit the generated code together with the `.proto` change. buf and protoc-gen-go are pinned and run through `go run` (see `Makefile` and `buf.gen.yaml`), so neither needs installing; `make proto BUF=buf` uses a local buf instead. Keep the protoc-gen-go version in `buf.gen.yaml` equal to `google.golang.org/protobuf` in `go.mod`. Don't edit `etllogpb/` by hand.

## Layout and design rules
- The library is the core. The CLI (under `cmd/`) is a thin wrapper over the public library API and must not contain its own logic for sinks, batching or the schema.
- Every destination implements one shared sink interface. Batching and retries wrap that interface (`Batcher`); they aren't reimplemented inside each sink, so they behave the same for every destination. Sinks report per-record rejections as `*WriteError`, which the Batcher drops rather than retries.
- Sinks that hold buffers must flush on `Close` and on context cancellation, so that a short-lived CLI invocation never drops records. `FileSink` fsyncs on every `Write`.
- Automatic field defaults live in `ApplyDefaults` (library), not the CLI: `started_at` from `ETLLOG_STARTED_AT`, `execution_environment` from the hostname. Values already set are never overwritten.
- Unit tests must not need real BigQuery or Kafka. Kafka tests use the in-process `kfake` cluster; BigQuery unit tests fake the `appender` interface. Live tests go in files tagged `//go:build live` and run with `make test-live`.
- The BigQuery columns are derived from the proto (`BigQuerySchema`): enums are written as their value names (STRING), Timestamps as TIMESTAMP, all columns NULLABLE. A new proto field type needs a mapping in `bqProtoType`, or `TestBigQuerySchemaFromProto` fails.
- Sibling directories in `../` (`bufarrowlib`, `duckflake`, `gcs_csv2pq`, `snowflake`) are separate modules. Don't import them through relative paths or edit them from here.
