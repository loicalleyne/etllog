package etllog

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/loicalleyne/etllog/etllogpb"
)

var _ Sink = (*KafkaSink)(nil)

func fakeKafka(t *testing.T, opts ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	c, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1), kfake.SeedTopics(1, "etl-logs")}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func consumeAll(t *testing.T, brokers []string, topic string, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("got %d of %d records before timeout", len(out), n)
		}
		out = append(out, fs.Records()...)
	}
	return out
}

func TestKafkaSinkProducesProtoJSONKeyedByJobName(t *testing.T) {
	c := fakeKafka(t)
	cfg := KafkaConfig{Brokers: c.ListenAddrs(), Topic: "etl-logs"}
	s, err := NewKafkaSink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	want := []*etllogpb.JobRun{rec("k.one"), rec("k.two"), rec("k.three")}
	if err := s.Write(ctx, want...); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got := consumeAll(t, c.ListenAddrs(), "etl-logs", 3)
	for i, r := range got {
		if string(r.Key) != want[i].GetJobName() {
			t.Errorf("record %d key %q, want %q", i, r.Key, want[i].GetJobName())
		}
		pr := &etllogpb.JobRun{}
		if err := protojson.Unmarshal(r.Value, pr); err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(pr, want[i]) {
			t.Errorf("record %d: got %v want %v", i, pr, want[i])
		}
	}
}

func TestKafkaSinkSASL(t *testing.T) {
	c := fakeKafka(t, kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-256", "etl", "secret"))
	good := KafkaConfig{Brokers: c.ListenAddrs(), Topic: "etl-logs", SASLMechanism: "scram-sha-256", SASLUsername: "etl", SASLPassword: "secret"}
	s, err := NewKafkaSink(good)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(context.Background(), rec("k.sasl")); err != nil {
		t.Fatalf("authenticated write failed: %v", err)
	}
	_ = s.Close(context.Background())

	bad := good
	bad.SASLPassword = "wrong"
	s, err = NewKafkaSink(bad)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Write(ctx, rec("k.sasl")); err == nil {
		t.Fatal("expected auth failure")
	}
	_ = s.Close(context.Background())
}

func TestKafkaSinkWriteRespectsContext(t *testing.T) {
	// No broker listens here, so the write can only end via ctx.
	s, err := NewKafkaSink(KafkaConfig{Brokers: []string{"127.0.0.1:1"}, Topic: "etl-logs"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := s.Write(ctx, rec("k.x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
	_ = s.Close(context.Background())
}

func TestKafkaSinkClosed(t *testing.T) {
	c := fakeKafka(t)
	s, err := NewKafkaSink(KafkaConfig{Brokers: c.ListenAddrs(), Topic: "etl-logs"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(context.Background(), rec("k.x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestKafkaConfigValidate(t *testing.T) {
	ok := KafkaConfig{Brokers: []string{"b:9092"}, Topic: "t"}
	for name, mod := range map[string]func(*KafkaConfig){
		"no brokers":    func(c *KafkaConfig) { c.Brokers = nil },
		"no topic":      func(c *KafkaConfig) { c.Topic = "" },
		"bad mechanism": func(c *KafkaConfig) { c.SASLMechanism = "gssapi" },
		"sasl no user":  func(c *KafkaConfig) { c.SASLMechanism = "plain"; c.SASLPassword = "p" },
		"user no sasl":  func(c *KafkaConfig) { c.SASLUsername = "u" },
	} {
		c := ok
		mod(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigFromEnvKafka(t *testing.T) {
	c, err := ConfigFromEnv(env(map[string]string{
		"ETLLOG_SINK":                 "kafka",
		"ETLLOG_KAFKA_BROKERS":        "a:9092, b:9092",
		"ETLLOG_KAFKA_TOPIC":          "etl-logs",
		"ETLLOG_KAFKA_TLS":            "true",
		"ETLLOG_KAFKA_SASL_MECHANISM": "PLAIN",
		"ETLLOG_KAFKA_SASL_USERNAME":  "u",
		"ETLLOG_KAFKA_SASL_PASSWORD":  "p",
	}))
	if err != nil {
		t.Fatal(err)
	}
	k := c.Kafka
	if len(k.Brokers) != 2 || k.Brokers[1] != "b:9092" || k.Topic != "etl-logs" || !k.TLS || k.SASLMechanism != "plain" || k.SASLPassword != "p" {
		t.Fatalf("got %+v", k)
	}
	if _, err := ConfigFromEnv(env(map[string]string{"ETLLOG_SINK": "kafka", "ETLLOG_KAFKA_TOPIC": "t"})); err == nil {
		t.Error("expected missing brokers error")
	}
	if _, err := ConfigFromEnv(env(map[string]string{"ETLLOG_SINK": "kafka", "ETLLOG_KAFKA_BROKERS": "a", "ETLLOG_KAFKA_TOPIC": "t", "ETLLOG_KAFKA_TLS": "yes please"})); err == nil {
		t.Error("expected bad TLS bool error")
	}
}

func TestConfigOpenKafka(t *testing.T) {
	c := fakeKafka(t)
	s, err := Config{Sink: SinkKafka, Kafka: KafkaConfig{Brokers: c.ListenAddrs(), Topic: "etl-logs"}}.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, s, rec("k.open"))
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	consumeAll(t, c.ListenAddrs(), "etl-logs", 1)
}

func TestKafkaConfigPlainNeedsTLS(t *testing.T) {
	c := KafkaConfig{Brokers: []string{"b:9092"}, Topic: "t", SASLMechanism: SASLPlain, SASLUsername: "u", SASLPassword: "p"}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), EnvKafkaTLS) {
		t.Fatalf("plain without TLS: got %v, want an error naming %s", err, EnvKafkaTLS)
	}
	c.TLS = true
	if err := c.Validate(); err != nil {
		t.Fatalf("plain with TLS: %v", err)
	}
	c.TLS, c.SASLMechanism = false, SASLScramSHA256 // SCRAM never sends the password itself
	if err := c.Validate(); err != nil {
		t.Fatalf("scram without TLS: %v", err)
	}
}

// consumeFor returns every record on topic, waiting until none arrive for 1s.
func consumeFor(t *testing.T, brokers []string, topic string) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		fs := cl.PollFetches(ctx)
		cancel()
		if len(fs.Records()) == 0 {
			return out
		}
		out = append(out, fs.Records()...)
	}
}

func TestBatcherDoesNotRetryPermanentKafkaErrors(t *testing.T) {
	c := fakeKafka(t)
	s, err := NewKafkaSink(KafkaConfig{Brokers: c.ListenAddrs(), Topic: "etl-logs"})
	if err != nil {
		t.Fatal(err)
	}
	b := NewBatcher(context.Background(), s, BatchOptions{MaxRetries: 3, RetryBackoff: time.Millisecond})
	huge := rec("a.huge")
	huge.Message = strings.Repeat("x", 2<<20) // over the 1 MB producer batch limit
	if err := b.Write(context.Background(), rec("a.one"), huge, rec("a.two")); err == nil {
		t.Fatal("want error for the oversized record")
	}
	if err := b.Close(context.Background()); err != nil {
		t.Logf("close: %v", err)
	}
	if got := consumeFor(t, c.ListenAddrs(), "etl-logs"); len(got) != 2 {
		t.Fatalf("got %d messages, want 2 (no duplicates from retries)", len(got))
	}
}
