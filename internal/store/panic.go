package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type PanicSettings struct {
	Start, End string
	UserID     int64
	Push, SMS  bool
	Mobiles    []string
}

const panicSettingsSQL = `
	SELECT coalesce(a.start_time::text,''),coalesce(a.end_time::text,''),
	       coalesce(a.user_id,$2),coalesce(a.is_notification=1,false),coalesce(a.is_sms=1,false),
	       ARRAY(SELECT trim(m.mobile) FROM public.tbl_alert_mobile m
	             WHERE m.alert_setting_id=a.id AND trim(m.mobile)<>'' ORDER BY m.id)
	FROM public.tbl_alert_setting a
	JOIN public.tbl_alert_master m ON m.id=a.alert_id
	WHERE a.service_id=$1 AND a.alert_id=6 AND a.is_active=1 AND m.is_active=1
	ORDER BY a.id LIMIT 1`

func (s *Store) PanicSettings(ctx context.Context, svc Service) (*PanicSettings, error) {
	if !svc.Active {
		return nil, nil
	}
	var settings PanicSettings
	err := s.pool.QueryRow(ctx, panicSettingsSQL, svc.ID, svc.UserID).
		Scan(&settings.Start, &settings.End, &settings.UserID, &settings.Push, &settings.SMS, &settings.Mobiles)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &settings, err
}

type PushTokens struct{ Android, IOS string }

const pushTokensSQL = `SELECT coalesce(trim(auid),''),coalesce(trim(iuid),'')
	FROM public.tbl_user_did WHERE user_id=$1`

func (s *Store) PushTokens(ctx context.Context, userID int64) ([]PushTokens, error) {
	rows, err := s.pool.Query(ctx, pushTokensSQL, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []PushTokens
	for rows.Next() {
		var tokens PushTokens
		if err := rows.Scan(&tokens.Android, &tokens.IOS); err != nil {
			return nil, err
		}
		result = append(result, tokens)
	}
	return result, rows.Err()
}

const panicLogSQL = `
	INSERT INTO public.tbl_panicalert_log
	    (sys_service_id,lastalerttime,alert_msg,readflag,gps_latitude,gps_longitude)
	SELECT $1::integer,$2::timestamp,$3::varchar,'0',$4::double precision,$5::double precision
	WHERE NOT EXISTS (
	  SELECT 1 FROM public.tbl_panicalert_log
	  WHERE sys_service_id=$1 AND lastalerttime=$2 AND alert_msg=$3
	    AND gps_latitude IS NOT DISTINCT FROM $4 AND gps_longitude IS NOT DISTINCT FROM $5)`

// InsertPanic deduplicates Kafka redeliveries in the existing table, which
// has no unique event key.
func (s *Store) InsertPanic(ctx context.Context, svc Service, gps time.Time, message string, lat, lon *float64) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	at := localStamp(gps)
	key := fmt.Sprintf("goa1002:panic:%d:%s", svc.ID, at.Format(time.RFC3339Nano))
	if _, err := tx.Exec(ctx, advisorySQL, key); err != nil {
		return false, err
	}
	// atltracking bounds alert_msg to varchar(255). Keep the full notification
	// text for push/SMS and use the same bounded text for duplicate checks.
	if r := []rune(message); len(r) > 255 {
		message = string(r[:255])
	}
	tag, err := tx.Exec(ctx, panicLogSQL, svc.ID, at, message, lat, lon)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() != 0, tx.Commit(ctx)
}
