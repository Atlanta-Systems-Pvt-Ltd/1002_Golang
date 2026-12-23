// Package kafkax is a thin wrapper over the franz-go Kafka client (pure Go, no
// cgo, so it builds on Windows and Linux with no C toolchain). It centralises
// producer/consumer construction so the durability settings live in exactly one
// place.
package kafkax

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TopicRaw       = "goa1002.raw"
	TopicTelemetry = "goa1002.telemetry"
	TopicDLQ       = "goa1002.dlq"
)

// Producer publishes packet events and records diverted to the DLQ.
type Producer struct {
	cl *kgo.Client
}

// NewProducer builds a durable producer:
//   - RequiredAcks(all): leader waits for all in-sync replicas before ack.
//   - Idempotent (franz-go default with acks=all): broker de-dupes retries.
//   - lz4 compression and a 20ms linger to batch effectively.
func NewProducer(brokers []string) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.RecordDeliveryTimeout(2*time.Minute),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{cl: cl}, nil
}

// PublishSync enqueues a record and blocks until the broker acknowledges it.
//
// The DLQ path uses this rather than Publish: a record is only dropped from the
// main pipeline once it is durably in atl16214.dlq, so the caller may commit the
// source offset immediately afterwards without risking silent loss.
func (p *Producer) PublishSync(ctx context.Context, topic, key string, value []byte, headers map[string]string) error {
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	}
	for k, v := range headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return p.cl.ProduceSync(ctx, rec).FirstErr()
}

// Close flushes and shuts the client down.
func (p *Producer) Close() { p.cl.Close() }

// NewConsumer builds a consumer-group client with auto-commit DISABLED. The
// consumer commits offsets manually, strictly after the database work commits,
// so a crash mid-batch redelivers rather than silently loses data.
func NewConsumer(brokers []string, group string, topics ...string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		// Start a brand-new group at the earliest offset so a fresh test run
		// drains everything already in the topic.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
}
