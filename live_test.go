//go:build live

// Live tests against real services. Run with:
//
//	ETLLOG_TEST_BIGQUERY_PROJECT=... ETLLOG_TEST_BIGQUERY_DATASET=... go test -tags live -run Live ./
//
// The dataset must exist; the test creates and deletes its own table. Set
// ETLLOG_TEST_KEEP_TABLE=1 to keep it for inspection: the test logs its
// name, and you delete it yourself.
package etllog

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/iterator"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/loicalleyne/etllog/etllogpb"
)

func TestLiveBigQuerySink(t *testing.T) {
	project, dataset := os.Getenv("ETLLOG_TEST_BIGQUERY_PROJECT"), os.Getenv("ETLLOG_TEST_BIGQUERY_DATASET")
	if project == "" || dataset == "" {
		// Fail rather than skip: -tags live means a live run was asked for,
		// and a skip would let `make test-live` report ok without testing.
		t.Fatal("set ETLLOG_TEST_BIGQUERY_PROJECT and ETLLOG_TEST_BIGQUERY_DATASET")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bq, err := bigquery.NewClient(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer bq.Close()
	tableID := fmt.Sprintf("etllog_live_%d", time.Now().UnixNano())
	tbl := bq.Dataset(dataset).Table(tableID)
	if err := tbl.Create(ctx, &bigquery.TableMetadata{Schema: BigQuerySchema()}); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("ETLLOG_TEST_KEEP_TABLE") == "1" {
		t.Logf("keeping table %s.%s.%s (ETLLOG_TEST_KEEP_TABLE=1); delete it yourself", project, dataset, tableID)
	} else {
		t.Cleanup(func() { _ = tbl.Delete(context.Background()) })
	}

	s, err := NewBigQuerySink(ctx, BigQueryConfig{Project: project, Dataset: dataset, Table: tableID})
	if err != nil {
		t.Fatal(err)
	}
	rows := int64(7)
	// Microsecond precision: BigQuery TIMESTAMP stores no finer.
	started := time.Date(2026, 11, 24, 10, 30, 15, 123456000, time.UTC)
	r := &etllogpb.JobRun{
		JobName: "live.bq.test", Status: etllogpb.Status_STATUS_SUCCESS,
		SourceType: etllogpb.SystemType_SYSTEM_TYPE_GCS, StartedAt: timestamppb.New(started),
		RowsAffected: &rows, Tags: []string{"Control"},
	}
	if err := s.Write(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}

	q := bq.Query(fmt.Sprintf("SELECT job_name, status, source_type, rows_affected, bytes_moved, started_at, ended_at, tags FROM `%s.%s.%s`", project, dataset, tableID))
	it, err := q.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []bigquery.Value
	if err := it.Next(&got); err != nil {
		t.Fatal(err)
	}
	if got[0] != "live.bq.test" || got[1] != "STATUS_SUCCESS" || got[2] != "SYSTEM_TYPE_GCS" || got[3] != int64(7) || got[4] != nil {
		t.Fatalf("got row %v", got)
	}
	// The sink writes Timestamps as int64 micros into a TIMESTAMP column.
	if ts, ok := got[5].(time.Time); !ok || !ts.Equal(started) {
		t.Fatalf("started_at = %v, want %v", got[5], started)
	}
	if got[6] != nil {
		t.Fatalf("ended_at = %v, want NULL", got[6])
	}
	if tags, ok := got[7].([]bigquery.Value); !ok || len(tags) != 1 || tags[0] != "Control" {
		t.Fatalf("tags = %v, want [Control]", got[7])
	}
	if err := it.Next(&got); err != iterator.Done {
		t.Fatalf("expected one row, got more (err=%v)", err)
	}
}
