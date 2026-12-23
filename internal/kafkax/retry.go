package kafkax

import (
	"context"
	"log/slog"
	"time"
)

// RetryBatch holds the current records until their work has succeeded.
func RetryBatch(ctx context.Context, log *slog.Logger, count int, do func() error) error {
	const (
		initialBackoff = 200 * time.Millisecond
		maxBackoff     = 30 * time.Second
	)

	backoff := initialBackoff
	for attempt := 1; ; attempt++ {
		err := do()
		if err == nil {
			if attempt > 1 {
				log.Warn("batch succeeded after retrying", "attempts", attempt, "count", count)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Loud at first, then quiet: a database that is down for an hour should
		// not fill the journal, but the first few failures must be visible.
		if attempt <= 3 || attempt%20 == 0 {
			log.Error("batch write failed, holding the batch and retrying",
				"attempt", attempt, "count", count, "backoff", backoff, "err", err)
		}

		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return ctx.Err()
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}
