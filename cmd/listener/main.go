package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/wiziot/goataximeter/internal/config"
	"github.com/wiziot/goataximeter/internal/kafkax"
	"github.com/wiziot/goataximeter/internal/logx"
	"github.com/wiziot/goataximeter/internal/model"
	"github.com/wiziot/goataximeter/internal/protocol"
	"github.com/wiziot/goataximeter/internal/store"
)

type server struct {
	log   *slog.Logger
	files *logx.Packets
	kafka *kafkax.Producer
	db    *store.Store
}

func main() {
	log := logx.New()
	if err := run(log); err != nil {
		log.Error("listener stopped", "err", err)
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
		return fmt.Errorf("postgres: %w", err)
	}
	defer db.Close()
	if !db.BookingAvailable {
		log.Warn("taximeter activation unavailable", "required_relations", "vehicle_booking_master, vehicle_booking_device")
	}
	kafka, err := kafkax.NewProducer(config.Brokers())
	if err != nil {
		return err
	}
	defer kafka.Close()
	addr := config.Env("LISTEN_ADDR", ":1002")
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	context.AfterFunc(ctx, func() { ln.Close() })
	srv := &server{log: log, files: &logx.Packets{Root: config.Env("PACKET_LOG_DIR", "logs")}, kafka: kafka, db: db}
	log.Info("TCP listener started", "address", ln.Addr(), "packet_log_dir", srv.files.Root)
	var clients sync.WaitGroup
	defer clients.Wait()
	slots := make(chan struct{}, 10000)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() == nil {
				stop()
				return err
			}
			return nil
		}
		select {
		case slots <- struct{}{}:
			clients.Go(func() {
				defer func() { <-slots }()
				srv.handleConn(ctx, conn)
			})
		default:
			conn.Close()
			log.Warn("connection limit reached")
		}
	}
}

type command struct {
	id      int64
	booking bool
}

type session struct {
	id, imei string
	conn     net.Conn
	pending  []command
}

func (s *server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	sess := &session{id: rand.Text(), conn: conn}
	err := protocol.Read(conn, func(raw string) { s.handlePacket(ctx, sess, raw) })
	reason := "ClientClosing"
	if err != nil && ctx.Err() == nil {
		reason = err.Error()
		s.log.Warn("client disconnected with error", "remote", conn.RemoteAddr(), "err", err)
	}
	s.file(sess.imei+"sessionclose.txt", reason)
}

func (s *server) handlePacket(ctx context.Context, sess *session, raw string) {
	m := model.Packet{Raw: raw, Kind: protocol.Classify(raw), SessionID: sess.id, ReceivedAt: time.Now().UTC()}
	if m.Kind == model.Tracking || m.Kind == model.Other {
		if imei := protocol.IMEI(raw); imei != "" && imei != sess.imei {
			sess.imei, sess.pending = imei, nil
		}
	}
	if m.Kind == model.Emergency && sess.imei == "" {
		// EPB's date is also numeric and must never become a device identifier.
		fields := strings.SplitN(raw, ",", 5)
		if len(fields) > 2 && protocol.IsIMEI(fields[2]) && len(fields[2]) == 15 {
			sess.imei = fields[2]
		}
	}
	m.IMEI = sess.imei
	if m.Kind == model.Response {
		first := strings.SplitN(raw[1:], "$", 2)[0]
		s.file("res.txt", first[:min(15, len(first))]+":"+raw)
	} else {
		s.deviceFile(sess.imei, raw)
	}
	s.publish(ctx, kafkax.TopicRaw, m, nil)
	switch m.Kind {
	case model.Response:
		s.response(ctx, sess, raw)
	case model.Tracking, model.Other:
		if sess.imei != "" {
			s.checkCommand(ctx, sess)
			s.activate(ctx, sess)
		}
		if m.Kind == model.Tracking {
			position, warning, err := protocol.TrackingPacket(strings.ReplaceAll(raw, "\x00", ""))
			if warning != nil {
				s.file("ODOMETER ERROR.txt", warning.Error())
			}
			m.Tracking = position
			s.publishParsed(ctx, m, err)
			if sess.imei != "" {
				s.checkCommand(ctx, sess)
			}
		}
	case model.Emergency:
		emergency, err := protocol.EmergencyPacket(strings.ReplaceAll(raw, "\x00", ""))
		m.Emergency = emergency
		s.publishParsed(ctx, m, err)
	}
}

func (s *server) publishParsed(ctx context.Context, m model.Packet, err error) {
	if err != nil {
		s.file("WrongProtocol/ErrorMessage.txt", err.Error()+"\n"+m.Raw)
		s.publish(ctx, kafkax.TopicDLQ, m, map[string]string{"dlq_reason": "parse_failed", "dlq_error": err.Error()})
		return
	}
	s.publish(ctx, kafkax.TopicTelemetry, m, nil)
}

func (s *server) publish(ctx context.Context, topic string, m model.Packet, headers map[string]string) {
	value, err := json.Marshal(m)
	if err == nil {
		key := m.IMEI
		if key == "" {
			key = m.SessionID
		}
		publish, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		err = s.kafka.PublishSync(publish, topic, key, value, headers)
	}
	if err != nil {
		s.log.Error("kafka publish failed", "topic", topic, "imei", m.IMEI, "err", err)
		s.file("error.txt", fmt.Sprintf("%s %s\n%s", topic, err, m.Raw))
	}
}

func (s *server) file(name, body string) {
	if err := s.files.Append(time.Now().In(config.IST), name, body); err != nil {
		s.log.Error("packet log write failed", "file", name, "err", err)
	}
}

func (s *server) deviceFile(imei, body string) {
	if imei == "" {
		imei = "unknown"
	}
	s.file("ReceivedData/"+imei+".txt", body)
}

func send(conn net.Conn, wire string) error {
	if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	n, err := io.WriteString(conn, wire)
	if err == nil && n != len(wire) {
		err = io.ErrShortWrite
	}
	return err
}

func (s *server) checkCommand(ctx context.Context, sess *session) {
	dbctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	id, err := s.db.DeliverPending(dbctx, sess.imei, func(wire string) error {
		if err := send(sess.conn, wire); err != nil {
			return err
		}
		s.deviceFile(sess.imei, "Command Sent To Device:"+wire)
		return nil
	})
	if id != 0 {
		sess.pending = append(sess.pending, command{id: id})
	}
	if err != nil {
		s.file("cmd_err.txt", err.Error())
	}
}

func (s *server) activate(ctx context.Context, sess *session) {
	if !s.db.BookingAvailable {
		return
	}
	dbctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	bookings, err := s.db.PendingBookings(dbctx, sess.imei)
	if err != nil {
		s.file("backendactivationerror.txt", err.Error())
		return
	}
	for _, b := range bookings {
		wire := protocol.FareCommand(sess.imei, b.TaxiType, b.Vehicle, b.Factor, b.Engine, b.VehicleType)
		if wire == "" {
			continue
		}
		if err := send(sess.conn, wire); err != nil {
			s.file("backendactivationerror.txt", err.Error())
			return
		}
		tracked := false
		for _, pending := range sess.pending {
			tracked = tracked || (pending.booking && pending.id == b.ID)
		}
		if !tracked {
			sess.pending = append(sess.pending, command{id: b.ID, booking: true})
		}
		s.deviceFile(sess.imei, "Taximeter Activation Fare Command:"+wire)
		if err := s.db.MarkBookingSent(dbctx, b.ID); err != nil {
			s.file("backendactivationerror.txt", err.Error())
		}
	}
}

func (s *server) response(ctx context.Context, sess *session, raw string) {
	if len(sess.pending) == 0 {
		return
	}
	s.deviceFile(sess.imei, "RESPONSE FROM DEVICE: '"+raw+"'")
	taximeter := strings.Contains(raw, "TAXIMETER")
	i := -1
	for j, p := range sess.pending {
		if p.booking == taximeter {
			i = j
			break
		}
		if !p.booking && i == -1 {
			i = j
		}
	}
	if i == -1 {
		return
	}
	pending := sess.pending[i]
	dbctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var err error
	if pending.booking {
		var vehicle string
		vehicle, err = s.db.CompleteBooking(dbctx, pending.id)
		if err == nil && vehicle != "" {
			wire := protocol.VehicleIDCommand(vehicle)
			if writeErr := send(sess.conn, wire); writeErr != nil {
				s.file("cmd_err.txt", writeErr.Error())
			} else {
				s.deviceFile(sess.imei, "VID Command Sent To Device:"+wire)
			}
		}
	} else {
		err = s.db.RecordResponse(dbctx, pending.id, strings.ReplaceAll(raw, "\x00", ""))
	}
	if err != nil {
		s.file("cmd_err.txt", err.Error())
		return
	}
	sess.pending = append(sess.pending[:i], sess.pending[i+1:]...)
}
