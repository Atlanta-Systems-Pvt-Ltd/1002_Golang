package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/wiziot/goataximeter/internal/model"
)

const pendingSQL = `
	SELECT id,command FROM public.tbl_send_command_log
	WHERE imei=$1 AND is_pending=1 AND command IS NOT NULL AND command<>''
	ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`
const markSentSQL = `UPDATE public.tbl_send_command_log SET send_time=$2,is_pending=0 WHERE id=$1`
const responseSQL = `UPDATE public.tbl_send_command_log SET response=$2,response_time=$3,is_pending=0 WHERE id=$1`

// DeliverPending claims a row only for the duration of its socket write.
func (s *Store) DeliverPending(ctx context.Context, imei string, send func(string) error) (int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var id int64
	var command string
	err = tx.QueryRow(ctx, pendingSQL, imei).Scan(&id, &command)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if err := send(command); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, markSentSQL, id, localStamp(time.Now())); err != nil {
		return id, err
	}
	return id, tx.Commit(ctx)
}

func (s *Store) RecordResponse(ctx context.Context, id int64, raw string) error {
	_, err := s.pool.Exec(ctx, responseSQL, id, raw, localStamp(time.Now()))
	return err
}

type Booking struct {
	ID                                             int64
	TaxiType, Vehicle, Factor, Engine, VehicleType string
}

const pendingBookingSQL = `
	SELECT DISTINCT vbm.id,vbm.taxi_type::text,vbm.vehicle_no::text,vbm.vehicle_k_factor::text,
	       vbm.cc_taxi::text,vbm.vehicle_type::text
	FROM public.vehicle_booking_master vbm
	JOIN public.vehicle_booking_device vbd ON vbm.id=vbd.booking_id
	WHERE vbd.imei=$1 AND vbm.is_pending=1 ORDER BY vbm.id`
const bookingSentSQL = `UPDATE public.vehicle_booking_master SET updated_on=$2 WHERE id=$1`
const bookingResponseSQL = `
	UPDATE public.vehicle_booking_master SET updated_on=$2,is_pending=0 WHERE id=$1
	RETURNING CASE WHEN taxi_type='Tourist' THEN vehicle_no::text ELSE '' END`
const emergencySQL = `
	INSERT INTO public.emergency_log
	(message_type,sys_service_id,packet_type,date,gps_validity,latitude,latitude_direction,
	 longitude,longitude_direction,altitude,speed,distance,provider,reply_number)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`

// checkOptional prepares SQL only after the required relations exist. The
// capabilities stay off when atltracking has no matching legacy storage.
func (s *Store) checkOptional(ctx context.Context) error {
	var booking, emergency bool
	err := s.pool.QueryRow(ctx, `
		SELECT to_regclass('public.vehicle_booking_master') IS NOT NULL
		   AND to_regclass('public.vehicle_booking_device') IS NOT NULL,
		       to_regclass('public.emergency_log') IS NOT NULL`).Scan(&booking, &emergency)
	if err != nil {
		return err
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	for _, feature := range []struct {
		enabled   bool
		available *bool
		queries   []string
	}{
		{booking, &s.BookingAvailable, []string{pendingBookingSQL, bookingSentSQL, bookingResponseSQL}},
		{emergency, &s.EmergencyAvailable, []string{emergencySQL}},
	} {
		if !feature.enabled {
			continue
		}
		*feature.available = true
		for _, query := range feature.queries {
			if _, err := conn.Conn().Prepare(ctx, "", query); err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) && (pgErr.Code == "42703" || pgErr.Code == "42883" || pgErr.Code == "42P01") {
					*feature.available = false
					break
				}
				return err
			}
		}
	}
	return nil
}

func (s *Store) PendingBookings(ctx context.Context, imei string) ([]Booking, error) {
	if !s.BookingAvailable {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, pendingBookingSQL, imei)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Booking
	for rows.Next() {
		var b Booking
		if err := rows.Scan(&b.ID, &b.TaxiType, &b.Vehicle, &b.Factor, &b.Engine, &b.VehicleType); err != nil {
			return nil, err
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

func (s *Store) MarkBookingSent(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, bookingSentSQL, id, localStamp(time.Now()))
	return err
}

func (s *Store) CompleteBooking(ctx context.Context, id int64) (string, error) {
	var vehicle string
	err := s.pool.QueryRow(ctx, bookingResponseSQL, id, localStamp(time.Now())).Scan(&vehicle)
	return vehicle, err
}

func (s *Store) InsertEmergency(ctx context.Context, p *model.EmergencyPosition, svc Service) error {
	if !s.EmergencyAvailable {
		return ErrMissingEmergency
	}
	_, err := s.pool.Exec(ctx, emergencySQL, p.MessageType, svc.ID, p.Type, p.GPSTime, p.Validity,
		p.Latitude, p.LatDir, p.Longitude, p.LonDir, p.Altitude, p.Speed, p.Distance, p.Provider, p.ReplyNumber)
	return err
}
