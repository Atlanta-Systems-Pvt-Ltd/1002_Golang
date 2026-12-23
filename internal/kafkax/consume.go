package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Consume writes or dead-letters each record before committing its offset.
func Consume(ctx context.Context, log *slog.Logger, cl *kgo.Client, process func(context.Context, *kgo.Record) error) error {
	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 200)
		for _, e := range fetches.Errors() {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(e.Err, kgo.ErrClientClosed) {
				return e.Err
			}
			log.Warn("Kafka poll failed", "topic", e.Topic, "err", e.Err)
		}
		records := fetches.Records()
		for _, rec := range records {
			if err := RetryBatch(ctx, log, 1, func() error {
				return process(ctx, rec)
			}); err != nil {
				return err
			}
		}
		if len(records) > 0 {
			commit, cancel := context.WithTimeout(ctx, 15*time.Second)
			err := cl.CommitRecords(commit, records...)
			cancel()
			if err != nil && ctx.Err() == nil {
				return fmt.Errorf("commit Kafka offsets: %w", err)
			}
		}
		cl.AllowRebalance()
	}
	return nil
}

func DeadLetter(ctx context.Context, p *Producer, rec *kgo.Record, reason string, cause error) error {
	return p.PublishSync(ctx, TopicDLQ, string(rec.Key), rec.Value, map[string]string{
		"dlq_reason": reason, "dlq_error": cause.Error(), "dlq_source_topic": rec.Topic,
		"dlq_source_part": strconv.Itoa(int(rec.Partition)), "dlq_source_off": strconv.FormatInt(rec.Offset, 10),
	})
}
