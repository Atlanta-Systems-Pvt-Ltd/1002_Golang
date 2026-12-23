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
	"github.com/wiziot/goataximeter/internal/notify"
	"github.com/wiziot/goataximeter/internal/store"
)

type alerter struct {
	log    *slog.Logger
	db     *store.Store
	notify *notify.Panic
	last   map[string]time.Time
}

func main() {
	log := logx.New()
	if err := run(log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("alerter stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	start, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := store.New(start, config.Env("POSTGRES_DSN_ATLTRACKING", ""), "auto")
	if err != nil {
		return err
	}
	defer db.Close()
	n, err := notify.NewPanic(os.Getenv("FCM_CREDENTIALS_FILE"), os.Getenv("INFOBIP_AUTHORIZATION"), os.Getenv("GEOCODE_URL"))
	if err != nil {
		return err
	}
	group := config.Env("ALERTER_CONSUMER_GROUP", "goa1002-alerter")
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
	a := &alerter{log: log, db: db, notify: n, last: make(map[string]time.Time)}
	log.Info("alerter started", "group", group, "push", n.PushEnabled(), "sms", n.SMSEnabled())
	return kafkax.Consume(ctx, log, cl, func(ctx context.Context, rec *kgo.Record) error {
		var m model.Packet
		if err := json.Unmarshal(rec.Value, &m); err != nil {
			return nil // pgwriter owns malformed-packet DLQ reporting.
		}
		if err := a.handle(ctx, m); err != nil {
			if reason, permanent := store.Permanent(err); permanent {
				return kafkax.DeadLetter(ctx, dlq, rec, "alert_"+reason, err)
			}
			return err
		}
		return nil
	})
}

func (a *alerter) handle(ctx context.Context, m model.Packet) error {
	epb := m.Kind == model.Emergency && m.Emergency != nil
	trackingAlert := m.Kind == model.Tracking && m.Tracking != nil && (m.Tracking.Type == "EA" || m.Tracking.Type == "TT")
	if m.IMEI == "" || !(epb || trackingAlert) {
		return nil
	}
	dbctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	svc, err := a.db.ResolveService(dbctx, m.IMEI)
	if errors.Is(err, store.ErrUnknownIMEI) {
		return nil
	}
	if err != nil {
		return err
	}
	if trackingAlert && m.Tracking.Type == "TT" {
		_, err = a.db.InsertPanic(dbctx, svc, m.Tracking.GPSTime,
			"Dear Customer , A tilt has been observed in your Vehicle "+svc.Vehicle, nil, nil)
		return err
	}
	settings, err := a.db.PanicSettings(dbctx, svc)
	if err != nil || settings == nil {
		return err
	}
	message := "Warning: Panic button has been pressed on vehicle " + svc.Vehicle
	alertText := message
	var gps time.Time
	var lat, lon *float64
	if epb {
		gps = m.Emergency.GPSTime
	} else {
		gps, lat, lon = m.Tracking.GPSTime, &m.Tracking.Latitude, &m.Tracking.Longitude
		alertText += " is " + a.notify.Address(ctx, *lat, *lon)
		message = alertText + " on  " + gps.In(config.IST).Format("2006-01-02 15:04:05")
	}
	added, err := a.db.InsertPanic(dbctx, svc, gps, message, lat, lon)
	if err != nil || !added {
		return err
	}
	now := time.Now().In(config.IST)
	if !withinWindow(now, settings.Start, settings.End) || now.Sub(a.last[m.SessionID]) < 15*time.Minute {
		return nil
	}
	for id, last := range a.last {
		if now.Sub(last) >= 15*time.Minute {
			delete(a.last, id)
		}
	}
	a.last[m.SessionID] = now
	if !epb {
		alertText += " on " + now.Format("2006-01-02 15:04:05")
	}
	a.send(ctx, settings, alertText)
	return nil
}

func withinWindow(now time.Time, start, end string) bool {
	from, e1 := time.Parse("15:04:05", start)
	to, e2 := time.Parse("15:04:05", end)
	if e1 != nil || e2 != nil {
		return false
	}
	clock := now.Format("15:04:05")
	f, t := from.Format("15:04:05"), to.Format("15:04:05")
	if t < f {
		return clock >= f || clock <= t
	}
	return clock >= f && clock <= t
}

func (a *alerter) send(ctx context.Context, settings *store.PanicSettings, message string) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if settings.Push && a.notify.PushEnabled() {
		tokens, err := a.db.PushTokens(ctx, settings.UserID)
		if err != nil {
			a.log.Warn("push token lookup failed", "err", err)
		}
		for _, pair := range tokens {
			if pair.Android != "" {
				if err := a.notify.Push(ctx, pair.Android, message, true); err != nil {
					a.log.Warn("Android push failed", "err", err)
				}
			}
			if pair.IOS != "" {
				if err := a.notify.Push(ctx, pair.IOS, message, false); err != nil {
					a.log.Warn("iOS push failed", "err", err)
				}
			}
		}
	}
	if settings.SMS && a.notify.SMSEnabled() {
		for _, mobile := range settings.Mobiles {
			if err := a.notify.SMS(ctx, mobile, message); err != nil {
				a.log.Warn("panic SMS failed", "err", err)
			}
		}
	}
}
