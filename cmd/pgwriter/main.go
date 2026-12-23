package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/wiziot/goataximeter/internal/config"
	"github.com/wiziot/goataximeter/internal/kafkax"
	"github.com/wiziot/goataximeter/internal/logx"
	"github.com/wiziot/goataximeter/internal/model"
	"github.com/wiziot/goataximeter/internal/store"
)

func main() {
	log := logx.New()
	if err := run(log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("pgwriter stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	start, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := store.New(start, config.Env("POSTGRES_DSN_ATLTRACKING", ""), config.Env("TELEMETRY_LAYOUT", "auto"))
	if err != nil {
		return err
	}
	defer db.Close()
	if !db.EmergencyAvailable {
		log.Warn("EPB database persistence unavailable", "required_relation", "emergency_log", "destination", kafkax.TopicDLQ)
	}
	group := config.Env("CONSUMER_GROUP", "goa1002-pgwriter")
	cl, err := kafkax.NewConsumer(config.Brokers(), group, kafkax.TopicTelemetry)
	if err != nil {
		return err
	}
	defer cl.CloseAllowingRebalance()
	dlq, err := kafkax.NewProducer(config.Brokers())
	if err != nil {
		return err
	}
	defer dlq.Close()
	log.Info("pgwriter started", "topic", kafkax.TopicTelemetry, "group", group)
	return kafkax.Consume(ctx, log, cl, func(ctx context.Context, rec *kgo.Record) error {
		var m model.Packet
		if err := json.Unmarshal(rec.Value, &m); err != nil {
			return kafkax.DeadLetter(ctx, dlq, rec, "decode_failed", err)
		}
		if (m.Kind != model.Tracking || m.Tracking == nil) && (m.Kind != model.Emergency || m.Emergency == nil) {
			return kafkax.DeadLetter(ctx, dlq, rec, "invalid_packet", errors.New("Kafka message does not contain a parsed tracking/EPB packet"))
		}
		if m.Tracking != nil && m.Tracking.Validity != "1" {
			return nil
		}
		dbctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if m.IMEI == "" {
			return kafkax.DeadLetter(ctx, dlq, rec, "unknown_imei", store.ErrUnknownIMEI)
		}
		svc, err := db.ResolveService(dbctx, m.IMEI)
		table := "emergency_log"
		if err == nil {
			if m.Kind == model.Tracking {
				table, err = db.InsertTelemetry(dbctx, m, svc)
			} else {
				err = db.InsertEmergency(dbctx, m.Emergency, svc)
			}
		}
		if err != nil {
			reason, permanent := store.Permanent(err)
			if !permanent {
				return err
			}
			log.Warn("packet routed to DLQ", "imei", m.IMEI, "reason", reason, "err", err)
			return kafkax.DeadLetter(ctx, dlq, rec, reason, err)
		}
		log.Info("packet persisted", "imei", m.IMEI, "service_id", svc.ID, "table", table)
		return nil
	})
}
