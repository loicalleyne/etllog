package etllog

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/loicalleyne/etllog/etllogpb"
)

// SASL mechanisms accepted in KafkaConfig.SASLMechanism.
const (
	SASLPlain       = "plain"
	SASLScramSHA256 = "scram-sha-256"
	SASLScramSHA512 = "scram-sha-512"
)

// KafkaConfig configures a KafkaSink.
type KafkaConfig struct {
	Brokers []string
	Topic   string
	// TLS dials brokers over TLS using the system root CAs.
	TLS bool
	// SASLMechanism is empty (no auth), plain, scram-sha-256 or scram-sha-512.
	// plain requires TLS, since it sends the password unencrypted.
	SASLMechanism string
	SASLUsername  string
	SASLPassword  string //nolint:gosec // config field, not a hard-coded credential
}

// Validate checks that brokers, topic and SASL settings are consistent.
func (c KafkaConfig) Validate() error {
	var errs []error
	if len(c.Brokers) == 0 {
		errs = append(errs, fmt.Errorf("%s is required for the kafka sink", EnvKafkaBrokers))
	}
	if c.Topic == "" {
		errs = append(errs, fmt.Errorf("%s is required for the kafka sink", EnvKafkaTopic))
	}
	switch c.SASLMechanism {
	case "":
		if c.SASLUsername != "" || c.SASLPassword != "" {
			errs = append(errs, fmt.Errorf("SASL username/password set but %s is empty", EnvKafkaSASLMechanism))
		}
	case SASLPlain, SASLScramSHA256, SASLScramSHA512:
		if c.SASLUsername == "" || c.SASLPassword == "" {
			errs = append(errs, fmt.Errorf("%s and %s are required with SASL", EnvKafkaSASLUsername, EnvKafkaSASLPassword))
		}
		// PLAIN sends the password as-is; without TLS anyone on the path can read it.
		if c.SASLMechanism == SASLPlain && !c.TLS {
			errs = append(errs, fmt.Errorf("%s=%s sends the password unencrypted: set %s=true, or use %s or %s",
				EnvKafkaSASLMechanism, SASLPlain, EnvKafkaTLS, SASLScramSHA256, SASLScramSHA512))
		}
	default:
		errs = append(errs, fmt.Errorf("%s=%q: want %s, %s or %s", EnvKafkaSASLMechanism, c.SASLMechanism, SASLPlain, SASLScramSHA256, SASLScramSHA512))
	}
	return errors.Join(errs...)
}

func (c KafkaConfig) mechanism() sasl.Mechanism {
	switch c.SASLMechanism {
	case SASLPlain:
		return plain.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsMechanism()
	case SASLScramSHA256:
		return scram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha256Mechanism()
	case SASLScramSHA512:
		return scram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha512Mechanism()
	}
	return nil
}

// KafkaSink produces each record as one Kafka message: the value is the
// record as protojson (same encoding as FileSink lines), the key is its
// job_name, so one job's runs stay in order on one partition.
type KafkaSink struct {
	cl     *kgo.Client
	mu     sync.RWMutex
	closed bool
}

// NewKafkaSink creates the producer client. It does not contact the brokers;
// connection and auth errors surface on the first Write.
func NewKafkaSink(c KafkaConfig) (*KafkaSink, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("etllog: kafka sink: %w", err)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(slices.Clone(c.Brokers)...),
		kgo.DefaultProduceTopic(c.Topic),
		kgo.ClientID("etllog"),
	}
	if c.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if m := c.mechanism(); m != nil {
		opts = append(opts, kgo.SASL(m))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("etllog: kafka sink: %w", err)
	}
	return &KafkaSink{cl: cl}, nil
}

// Write produces recs and waits until all are acknowledged or ctx is done.
// Every record is encoded before anything is sent.
func (s *KafkaSink) Write(ctx context.Context, recs ...*etllogpb.JobRun) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	krs := make([]*kgo.Record, len(recs))
	for i, r := range recs {
		if r == nil {
			return fmt.Errorf("etllog: record %d is nil", i)
		}
		v, err := ndjson.Marshal(r)
		if err != nil {
			return fmt.Errorf("etllog: encode record %d: %w", i, err)
		}
		krs[i] = &kgo.Record{Key: []byte(r.GetJobName()), Value: v}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	var errs []error
	for _, res := range s.cl.ProduceSync(ctx, krs...) {
		if res.Err != nil {
			errs = append(errs, fmt.Errorf("record for job %s: %w", res.Record.Key, res.Err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		err = fmt.Errorf("etllog: kafka produce: %w", err)
		// franz-go retries transient errors itself until ctx ends, so any
		// other failure is permanent: resending would only duplicate the
		// records that were delivered.
		if ctx.Err() == nil {
			return permanentError{err}
		}
		return err
	}
	return nil
}

// Close waits for in-flight produces (bounded by ctx) and closes the client.
func (s *KafkaSink) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.cl.Flush(ctx)
	s.cl.Close()
	if err != nil {
		return fmt.Errorf("etllog: kafka flush: %w", err)
	}
	return nil
}
