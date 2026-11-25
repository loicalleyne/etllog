// Command etllog writes ETL job-run log records to the sink configured by
// environment variables (see -h). It is a thin wrapper over the etllog
// library. Diagnostics go to stderr; stdout is left empty.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog"
	"github.com/loicalleyne/etllog/etllogpb"
)

const (
	exitOK      = 0
	exitFailure = 1 // the sink failed
	exitUsage   = 2 // bad flags, env or input
)

func main() {
	os.Exit(run(os.Args[1:], os.LookupEnv, os.Stdin, os.Stdout, os.Stderr))
}

type tags []string

func (t *tags) String() string     { return strings.Join(*t, ",") }
func (t *tags) Set(v string) error { *t = append(*t, v); return nil }

func run(args []string, lookup func(string) (string, bool), stdin io.Reader, stdout io.Writer, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "now" {
		if len(args) > 1 {
			fmt.Fprintln(stderr, "etllog: now takes no arguments")
			return exitUsage
		}
		fmt.Fprintln(stdout, time.Now().Format(time.RFC3339Nano))
		return exitOK
	}
	fs := flag.NewFlagSet("etllog", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		sink, filePath                   = fs.String("sink", "", "override "+etllog.EnvSink), fs.String("file-path", "", "override "+etllog.EnvFilePath)
		useStdin                         = fs.Bool("stdin", false, "read NDJSON JobRun records from stdin instead of record flags")
		jobName, status, message         = fs.String("job-name", "", "job name, e.g. sales.pg_to_bq.orders (required)"), fs.String("status", "", "success|error|fail|skip (required)"), fs.String("message", "", "free text or JSON")
		srcType, srcURI, dstType, dstURI = fs.String("source-type", "", "postgresql|kafka|gcs|snowflake|bigquery|file"), fs.String("source-uri", "", "source location"), fs.String("dest-type", "", "same values as -source-type"), fs.String("dest-uri", "", "destination location")
		serviceAccount, execEnv          = fs.String("service-account", "", "service account the job ran as"), fs.String("execution-environment", "", "e.g. Cloud Run, ECS (default: hostname)")
		startedAt, endedAt               = fs.String("started-at", "", "RFC 3339 start time (default: $ETLLOG_STARTED_AT)"), fs.String("ended-at", "", "RFC 3339 end time (default: now)")
		rowsAffected, bytesMoved         = fs.Int64("rows-affected", 0, "rows affected (omitted unless set)"), fs.Int64("bytes-moved", 0, "bytes moved (omitted unless set)")
		recTags                          tags
	)
	fs.Var(&recTags, "tag", "tag; repeat for several")
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: etllog [flags]
       etllog -stdin < records.ndjson
       etllog now    print the current time (RFC 3339), for ETLLOG_STARTED_AT

Writes one JobRun log record (from flags) or many (NDJSON on stdin).

Environment (flags override):
  ETLLOG_SINK                  file | kafka | bigquery (required)
  ETLLOG_STARTED_AT            default started_at; set it at job start with
                               export ETLLOG_STARTED_AT=$(etllog now)
  ETLLOG_TIMEOUT               max time for the whole run, incl. retries (default 30s)
  ETLLOG_FILE_PATH             file sink: path to append to
  ETLLOG_KAFKA_BROKERS         kafka sink: comma-separated host:port
  ETLLOG_KAFKA_TOPIC           kafka sink: topic
  ETLLOG_KAFKA_TLS             kafka sink: true to use TLS
  ETLLOG_KAFKA_SASL_MECHANISM  kafka sink: plain (needs TLS) | scram-sha-256 | scram-sha-512
  ETLLOG_KAFKA_SASL_USERNAME   kafka sink: SASL username
  ETLLOG_KAFKA_SASL_PASSWORD   kafka sink: SASL password
  ETLLOG_BIGQUERY_PROJECT      bigquery sink: project (credentials: Application Default Credentials)
  ETLLOG_BIGQUERY_DATASET      bigquery sink: dataset
  ETLLOG_BIGQUERY_TABLE        bigquery sink: table
  ETLLOG_BATCH_MAX_RECORDS     flush after this many records (0 = off)
  ETLLOG_BATCH_MAX_BYTES       flush at this many encoded bytes (0 = off)
  ETLLOG_BATCH_FLUSH_INTERVAL  flush after this long, e.g. 5s (0 = off)
  ETLLOG_BATCH_MAX_RETRIES     retry a failed write this many times (0 = off)
  ETLLOG_BATCH_RETRY_BACKOFF   first retry delay, doubling each time (default 500ms)
  ETLLOG_BATCH_RETRY_MAX_BACKOFF  retry delay cap (default 30s)
  ETLLOG_BATCH_FLUSH_TIMEOUT   max time for an interval flush, incl. retries (default 30s)

execution_environment defaults to this machine's hostname.

Exit status: 0 ok, 1 sink failed, 2 bad usage or input.

Flags:
`)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	usage := func(format string, a ...any) int {
		// Library errors already carry the "etllog: " prefix; don't repeat it.
		msg := strings.ReplaceAll(fmt.Sprintf(format, a...), "etllog: ", "")
		fmt.Fprintf(stderr, "etllog: %s\n", msg)
		return exitUsage
	}
	if fs.NArg() > 0 {
		return usage("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	cfg, err := etllog.ConfigFromEnv(func(k string) (string, bool) {
		// Flags take precedence; skip env validation errors for values a flag replaces.
		switch {
		case k == etllog.EnvSink && set["sink"]:
			return *sink, true
		case k == etllog.EnvFilePath && set["file-path"]:
			return *filePath, true
		}
		return lookup(k)
	})
	if err != nil {
		return usage("%v", err)
	}

	var (
		recs  []*etllogpb.JobRun
		lines []int // stdin line of each record, for error messages
	)
	if *useStdin {
		for name := range set {
			if name != "stdin" && name != "sink" && name != "file-path" {
				return usage("-stdin cannot be combined with record flag -%s", name)
			}
		}
		if recs, lines, err = readNDJSON(stdin); err != nil {
			return usage("stdin: %v", err)
		}
	} else {
		r := &etllogpb.JobRun{
			JobName: *jobName, Message: *message, SourceUri: *srcURI, DestUri: *dstURI,
			ServiceAccount: *serviceAccount, ExecutionEnvironment: *execEnv, Tags: recTags,
		}
		if !set["job-name"] {
			return usage("-job-name is required")
		}
		if !set["status"] {
			return usage("-status is required")
		}
		if r.Status, err = etllog.ParseStatus(*status); err != nil {
			return usage("-status: %v", err)
		}
		for _, e := range []struct {
			flag string
			val  string
			dst  *etllogpb.SystemType
		}{{"source-type", *srcType, &r.SourceType}, {"dest-type", *dstType, &r.DestType}} {
			if set[e.flag] {
				if *e.dst, err = etllog.ParseSystemType(e.val); err != nil {
					return usage("-%s: %v", e.flag, err)
				}
			}
		}
		if r.StartedAt, err = parseTime("started-at", *startedAt); err != nil {
			return usage("%v", err)
		}
		if r.EndedAt, err = parseTime("ended-at", *endedAt); err != nil {
			return usage("%v", err)
		}
		if set["rows-affected"] {
			r.RowsAffected = rowsAffected
		}
		if set["bytes-moved"] {
			r.BytesMoved = bytesMoved
		}
		recs = []*etllogpb.JobRun{r}
	}
	now := timestamppb.Now()
	for i, r := range recs {
		if r.GetEndedAt() == nil {
			r.EndedAt = now
		}
		if err := etllog.ApplyDefaults(r, lookup); err != nil {
			return usage("%v", err)
		}
		// Validate after the defaults, which can make started_at later
		// than ended_at. This is the only check for flag-built records.
		if err := etllog.ValidateRecord(r); err != nil {
			if *useStdin {
				return usage("stdin: line %d: %v", lines[i], err)
			}
			return usage("%v", err)
		}
	}

	// One deadline for the whole run, so a destination that is down makes
	// the CLI fail instead of hanging the pipeline. A signal cancels the
	// write, but Close still gets to flush until the same deadline.
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	deadline := time.Now().Add(cfg.Timeout)
	ctx, cancel := context.WithDeadline(sigCtx, deadline)
	defer cancel()
	closeCtx, cancelClose := context.WithDeadline(context.WithoutCancel(sigCtx), deadline)
	defer cancelClose()
	s, err := cfg.Open(ctx)
	if err != nil {
		fmt.Fprintf(stderr, "etllog: %s\n", strings.ReplaceAll(err.Error(), "etllog: ", ""))
		return exitFailure
	}
	werr := s.Write(ctx, recs...)
	if err := errors.Join(werr, s.Close(closeCtx)); err != nil {
		fmt.Fprintf(stderr, "etllog: %s\n", strings.ReplaceAll(err.Error(), "etllog: ", ""))
		return exitFailure
	}
	return exitOK
}

// parseTime parses flag -name, returning nil when it wasn't given.
func parseTime(name, v string) (*timestamppb.Timestamp, error) {
	if v == "" {
		return nil, nil
	}
	return etllog.ParseTime("-"+name, v)
}

// readNDJSON parses every line before anything is written, so bad input
// never produces a partial log. It also returns each record's line number,
// so validation errors in run point at the right line.
func readNDJSON(r io.Reader) ([]*etllogpb.JobRun, []int, error) {
	var (
		recs  []*etllogpb.JobRun
		lines []int
	)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		rec := &etllogpb.JobRun{}
		if err := protojson.Unmarshal([]byte(line), rec); err != nil {
			return nil, nil, fmt.Errorf("line %d: %w", n, err)
		}
		recs = append(recs, rec)
		lines = append(lines, n)
	}
	if err := sc.Err(); err != nil {
		return nil, nil, err
	}
	if len(recs) == 0 {
		return nil, nil, errors.New("no records")
	}
	return recs, lines, nil
}
