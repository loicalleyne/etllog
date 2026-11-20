package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	in := `{"jobName":"a.one","status":"STATUS_SUCCESS"}` + "\n\n" + `{"job_name":"a.two","status":"STATUS_FAIL"}` + "\n"
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": path, "ETLLOG_BATCH_MAX_RECORDS": "100"}, in, "-stdin")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if got := readRecords(t, path); len(got) != 2 || got[1].GetJobName() != "a.two" {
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

func TestCLIUsageErrors(t *testing.T) {
	file := map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "x")}
	for name, tc := range map[string]struct {
		env  map[string]string
		args []string
		want string
	}{
		"no sink":         {nil, []string{"-job-name", "a.b", "-status", "success"}, "ETLLOG_SINK"},
		"bad job name":    {file, []string{"-job-name", "Bad", "-status", "success"}, "job_name"},
		"missing status":  {file, []string{"-job-name", "a.b"}, "status"},
		"bad status":      {file, []string{"-job-name", "a.b", "-status", "ok"}, "status"},
		"bad time":        {file, []string{"-job-name", "a.b", "-status", "success", "-started-at", "yesterday"}, "started-at"},
		"unknown flag":    {file, []string{"-nope"}, "nope"},
		"stray args":      {file, []string{"-job-name", "a.b", "-status", "success", "extra"}, "extra"},
		"stdin and flags": {file, []string{"-stdin", "-job-name", "a.b"}, "-stdin"},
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

func TestCLISinkFailure(t *testing.T) {
	code, _, stderr := runCLI(t, map[string]string{"ETLLOG_SINK": "file", "ETLLOG_FILE_PATH": filepath.Join(t.TempDir(), "missing", "x")}, "",
		"-job-name", "a.b", "-status", "success")
	if code != exitFailure || stderr == "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
}
