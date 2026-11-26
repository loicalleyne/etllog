package main

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/loicalleyne/etllog/etllogpb"
)

func envMap(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func runCLI(t *testing.T, env map[string]string, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(args, envMap(env), strings.NewReader(stdin), &out, &errb)
	return code, out.String(), errb.String()
}

func readRecords(t *testing.T, path string) []*etllogpb.JobRun {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // test temp file
	if err != nil {
		t.Fatal(err)
	}
	var out []*etllogpb.JobRun
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		r := &etllogpb.JobRun{}
		if err := protojson.Unmarshal([]byte(line), r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestCLIWritesRecordFromFlags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	code, stdout, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path}, "",
		"-job-name", "sales.pg_to_bq.orders", "-status", "success",
		"-source-type", "postgresql", "-source-uri", "public.orders",
		"-dest-type", "bigquery", "-dest-uri", "p.d.orders",
		"-started-at", "2026-11-20T10:00:00Z", "-ended-at", "2026-11-20T10:05:00Z",
		"-rows-affected", "42", "-tag", "Control", "-tag", "Direct", "-message", "ok")
	if code != 0 {
		t.Fatalf("exit %d, stderr: %s", code, stderr)
	}
	if stdout != "" {
		t.Errorf("stdout should be empty, got %q", stdout)
	}
	got := readRecords(t, path)
	if len(got) != 1 {
		t.Fatalf("got %d records", len(got))
	}
	r := got[0]
	if r.GetJobName() != "sales.pg_to_bq.orders" || r.GetStatus() != etllogpb.Status_STATUS_SUCCESS ||
		r.GetSourceType() != etllogpb.SystemType_SYSTEM_TYPE_POSTGRESQL || r.GetDestUri() != "p.d.orders" ||
		r.GetRowsAffected() != 42 || r.BytesMoved != nil || len(r.GetTags()) != 2 ||
		r.GetEndedAt().AsTime().Sub(r.GetStartedAt().AsTime()).Minutes() != 5 {
		t.Fatalf("unexpected record: %v", r)
	}
}

func TestCLIFlagsOverrideEnv(t *testing.T) {
	dir := t.TempDir()
	envPath, flagPath := filepath.Join(dir, "env.ndjson"), filepath.Join(dir, "flag.ndjson")
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "kafka", "ETLLOG_FILE_PATH": envPath}, "",
		"-sink", "file", "-file-path", flagPath, "-job-name", "a.b", "-status", "skip")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if _, err := os.Stat(envPath); err == nil {
		t.Error("env path should not be written")
	}
	if len(readRecords(t, flagPath)) != 1 {
		t.Error("flag path should have one record")
	}
}

func TestCLIEndedAtDefaultsToNow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path}, "",
		"-job-name", "a.b", "-status", "error")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if r := readRecords(t, path)[0]; r.GetEndedAt() == nil || r.GetStartedAt() != nil {
		t.Fatalf("want ended_at set and started_at unset, got %v", r)
	}
}

func TestCLIStdinNDJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS"}` + "\n\n" + `{"job_name":"a.two","status":"STATUS_FAIL","rows_affected":42}` + "\n" // bare JSON number, as Python's json.dumps writes it
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path, "ETLLOG_BATCH_MAX_RECORDS": "100"}, in, "-stdin")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if got := readRecords(t, path); len(got) != 2 || got[1].GetJobName() != "a.two" || got[1].GetRowsAffected() != 42 {
		t.Fatalf("got %v", got)
	}
}

func TestCLIStdinRejectsBadLineWritesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS"}` + "\n" + `{"jobName":"Bad Name","status":"STATUS_SUCCESS"}` + "\n"
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path}, in, "-stdin")
	if code != exitUsage || !strings.Contains(stderr, "line 2") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	if _, err := os.Stat(path); err == nil {
		t.Error("no file should be created when input is invalid")
	}
}

func TestCLIStdinRejectsNegativeCounts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS","bytesMoved":"-3"}` + "\n"
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path}, in, "-stdin")
	if code != exitUsage || !strings.Contains(stderr, "bytes_moved") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

// The start-after-end check runs after defaults, so it must still name the
// input line (not the record count, which differs once there are blank lines).
func TestCLIStdinStartAfterEndNamesLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS","endedAt":"2026-01-01T00:00:00Z"}` + "\n\n\n" +
		`{"jobName":"a.two","status":"STATUS_SUCCESS","endedAt":"2026-01-01T00:00:00Z"}` + "\n"
	env := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path, "ETLLOG_STARTED_AT": "2026-06-01T00:00:00Z"}
	code, _, stderr := runCLI(t, env, in, "-stdin")
	if code != exitUsage || !strings.Contains(stderr, "stdin: line 1: started_at") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	in = `{"jobName":"a.one","status":"STATUS_SUCCESS","startedAt":"2025-01-01T00:00:00Z"}` + "\n\n\n" +
		`{"jobName":"a.two","status":"STATUS_SUCCESS","endedAt":"2026-01-01T00:00:00Z"}` + "\n"
	code, _, stderr = runCLI(t, env, in, "-stdin")
	if code != exitUsage || !strings.Contains(stderr, "stdin: line 4: started_at") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

func TestCLIStdinRejectsUnknownEnum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	in := `{"jobName":"a.one","status":99}` + "\n"
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path}, in, "-stdin")
	if code != exitUsage || !strings.Contains(stderr, "unknown enum value 99") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

func TestCLIUsageErrors(t *testing.T) {
	file := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "x")}
	for name, tc := range map[string]struct {
		env  map[string]string
		args []string
		want string
	}{
		"no sink":         {nil, []string{"-job-name", "a.b", "-status", "success"}, "ETLLOG_SINK"},
		"bad job name":    {file, []string{"-job-name", "Bad", "-status", "success"}, "job_name"},
		"missing name":    {file, []string{"-status", "success"}, "-job-name is required"},
		"missing status":  {file, []string{"-job-name", "a.b"}, "status"},
		"bad status":      {file, []string{"-job-name", "a.b", "-status", "ok"}, "status"},
		"bad time":        {file, []string{"-job-name", "a.b", "-status", "success", "-started-at", "yesterday"}, "started-at"},
		"unknown flag":    {file, []string{"-nope"}, "nope"},
		"stray args":      {file, []string{"-job-name", "a.b", "-status", "success", "extra"}, "extra"},
		"stdin and flags": {file, []string{"-stdin", "-job-name", "a.b"}, "-stdin"},
		"negative rows":   {file, []string{"-job-name", "a.b", "-status", "success", "-rows-affected", "-1"}, "rows_affected"},
		"negative bytes":  {file, []string{"-job-name", "a.b", "-status", "success", "-bytes-moved", "-1"}, "bytes_moved"},
		"start after end": {file, []string{"-job-name", "a.b", "-status", "success", "-started-at", "2026-11-20T12:00:00Z", "-ended-at", "2026-11-20T10:00:00Z"}, "after ended_at"},
		"future env start": {
			map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": file["ETLLOG_FILE_PATH"], "ETLLOG_STARTED_AT": "2999-01-01T00:00:00Z"},
			[]string{"-job-name", "a.b", "-status", "success"},
			"after ended_at",
		},
	} {
		code, stdout, stderr := runCLI(t, tc.env, "", tc.args...)
		if code != exitUsage || !strings.Contains(stderr, tc.want) || stdout != "" {
			t.Errorf("%s: exit %d, stderr %q", name, code, stderr)
		}
	}
}

func TestCLIHelp(t *testing.T) {
	code, stdout, stderr := runCLI(t, nil, "", "-h")
	if code != 0 || stdout != "" || !strings.Contains(stderr, "ETLLOG_SINK") {
		t.Fatalf("exit %d stdout %q stderr %q", code, stdout, stderr)
	}
}

// TestEnvVarsDocumented fails when an Env* constant in the library is
// missing from the -h text or the README, so the docs can't drift.
func TestEnvVarsDocumented(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "../../config.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	ast.Inspect(f, func(n ast.Node) bool {
		if vs, ok := n.(*ast.ValueSpec); ok && len(vs.Names) == 1 && strings.HasPrefix(vs.Names[0].Name, "Env") {
			if lit, ok := vs.Values[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				names = append(names, strings.Trim(lit.Value, `"`))
			}
		}
		return true
	})
	if len(names) < 10 {
		t.Fatalf("found only %d Env* constants in config.go; parser out of date?", len(names))
	}
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, _, help := runCLI(t, nil, "", "-h")
	for _, n := range names {
		if !strings.Contains(help, n) {
			t.Errorf("%s missing from -h usage text (cmd/etllog/main.go)", n)
		}
		if !strings.Contains(string(readme), "`"+n+"`") {
			t.Errorf("%s missing from README.md", n)
		}
	}
}

func TestCLISinkFailure(t *testing.T) {
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "missing", "x")}, "",
		"-job-name", "a.b", "-status", "success")
	if code != exitFailure || stderr == "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
}

func TestCLIStartedAtAndHostFromEnv(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Skip(err)
	}
	path := filepath.Join(t.TempDir(), "log.ndjson")
	env := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path, "ETLLOG_STARTED_AT": "2026-11-20T10:00:00Z"}
	if code, _, stderr := runCLI(t, env, "", "-job-name", "a.b", "-status", "success"); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	// Flags win over the defaults.
	if code, _, stderr := runCLI(t, env, "", "-job-name", "a.b", "-status", "success",
		"-started-at", "2026-11-20T11:00:00Z", "-execution-environment", "ECS"); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	got := readRecords(t, path)
	if got[0].GetStartedAt().AsTime().Hour() != 10 || got[0].GetExecutionEnvironment() != host {
		t.Errorf("defaults not applied: %v", got[0])
	}
	if got[1].GetStartedAt().AsTime().Hour() != 11 || got[1].GetExecutionEnvironment() != "ECS" {
		t.Errorf("flags should win: %v", got[1])
	}
}

func TestCLIStdinGetsDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.ndjson")
	env := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path, "ETLLOG_STARTED_AT": "2026-11-20T10:00:00Z"}
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS"}` + "\n" + `{"jobName":"a.two","status":"STATUS_SUCCESS","startedAt":"2026-11-20T11:00:00Z","endedAt":"2026-11-20T12:00:00Z"}` + "\n"
	if code, _, stderr := runCLI(t, env, in, "-stdin"); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	got := readRecords(t, path)
	if got[0].GetStartedAt().AsTime().Hour() != 10 || got[1].GetStartedAt().AsTime().Hour() != 11 || got[0].GetExecutionEnvironment() == "" ||
		got[0].GetEndedAt() == nil || got[1].GetEndedAt().AsTime().Hour() != 12 {
		t.Fatalf("got %v", got)
	}
}

func TestCLIBadStartedAtEnv(t *testing.T) {
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "x"), "ETLLOG_STARTED_AT": "yesterday"}, "",
		"-job-name", "a.b", "-status", "success")
	if code != 2 || !strings.Contains(stderr, "ETLLOG_STARTED_AT") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

func TestCLINow(t *testing.T) {
	before := time.Now().Truncate(time.Second)
	code, stdout, stderr := runCLI(t, nil, "", "now")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(stdout))
	if err != nil || !strings.HasSuffix(stdout, "\n") {
		t.Fatalf("stdout %q: %v", stdout, err)
	}
	if ts.Before(before) || ts.After(time.Now()) {
		t.Fatalf("now printed %v", ts)
	}
	if code, _, _ := runCLI(t, nil, "", "now", "extra"); code != 2 {
		t.Errorf("now with args: exit %d, want 2", code)
	}
}

func TestCLITimeoutEnvValidated(t *testing.T) {
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "x"), "ETLLOG_TIMEOUT": "0s"}, "",
		"-job-name", "a.b", "-status", "success")
	if code != 2 || !strings.Contains(stderr, "ETLLOG_TIMEOUT") {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
}

func TestCLIUnreachableSinkTimesOut(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the timeout")
	}
	// Nothing listens on port 1: the Kafka client retries until its ctx ends.
	env := map[string]string{"ETLLOG_SINK": "kafka", "ETLLOG_KAFKA_BROKERS": "127.0.0.1:1", "ETLLOG_KAFKA_TOPIC": "t", "ETLLOG_TIMEOUT": "1s"}
	done := make(chan int, 1)
	var stderr string
	go func() {
		var code int
		code, _, stderr = runCLI(t, env, "", "-job-name", "a.b", "-status", "error")
		done <- code
	}()
	select {
	case code := <-done:
		if code != exitFailure || !strings.Contains(stderr, "deadline") {
			t.Fatalf("exit %d, stderr %q", code, stderr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CLI still running 10s after a 1s timeout")
	}
}
