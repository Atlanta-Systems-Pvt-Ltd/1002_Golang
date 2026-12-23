// Package store accesses the existing atltracking PostgreSQL schema.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/wiziot/goataximeter/internal/config"
	"github.com/wiziot/goataximeter/internal/model"
)

var (
	ErrUnknownIMEI      = errors.New("IMEI has no atltracking service")
	ErrMissingTelemetry = errors.New("no writable atltracking telemetry table for GPS time")
	ErrMissingEmergency = errors.New("atltracking has no compatible emergency_log")
)

type Store struct {
	pool                                 *pgxpool.Pool
	layout                               string
	mu                                   sync.Mutex
	tables                               map[string]cachedTarget
	BookingAvailable, EmergencyAvailable bool
}

type Service struct {
	ID, UserID int64
	UTCOffset  int
	Vehicle    string
	Active     bool
}

func New(ctx context.Context, dsn, layout string) (*Store, error) {
	if dsn == "" {
		return nil, errors.New("POSTGRES_DSN_ATLTRACKING is required")
	}
	switch layout {
	case "auto", "daily", "monthly", "base":
	default:
		return nil, fmt.Errorf("invalid TELEMETRY_LAYOUT %q", layout)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid POSTGRES_DSN_ATLTRACKING")
	}
	if cfg.ConnConfig.Database != "atltracking" {
		return nil, errors.New("POSTGRES_DSN_ATLTRACKING must select atltracking")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool, layout: layout, tables: make(map[string]cachedTarget)}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if err := s.checkOptional(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() { s.pool.Close() }

const resolveSQL = `
	SELECT s.id, coalesce(s.sys_user_id,0), coalesce(t.utc_offset,330),
	       coalesce(s.veh_reg,''), coalesce(s.is_active=1,false)
	FROM public.tbl_devices d
	JOIN public.tbl_services s ON s.sys_device_id=d.id
	LEFT JOIN public.tbl_users u ON u.id=s.sys_user_id
	LEFT JOIN public.tbl_timezone t ON t.id=u.timezone_id
	WHERE d.imei=$1
	ORDER BY (s.port_no=1002) DESC NULLS LAST, s.is_active DESC NULLS LAST, s.id
	LIMIT 1`

func (s *Store) ResolveService(ctx context.Context, imei string) (Service, error) {
	var svc Service
	err := s.pool.QueryRow(ctx, resolveSQL, imei).
		Scan(&svc.ID, &svc.UserID, &svc.UTCOffset, &svc.Vehicle, &svc.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrUnknownIMEI
	}
	return svc, err
}

type target struct {
	name    string
	columns map[string]bool
}

type cachedTarget struct {
	target target
	until  time.Time
}

const targetSQL = `
	SELECT a.attname, a.attname='id' AND (a.atthasdef OR a.attidentity<>'') AS generated_id
	FROM pg_catalog.pg_attribute a
	JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
	JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
	WHERE n.nspname='public' AND c.relname=$1 AND c.relkind IN ('r','p')
	  AND a.attnum>0 AND NOT a.attisdropped`

func (s *Store) tableFor(ctx context.Context, gps time.Time, offset int) (target, error) {
	day := "tbl_telemetry_" + gps.UTC().Add(time.Duration(offset)*time.Minute).Format("02012006")
	month := "tbl_telemetry_" + strings.ToLower(gps.UTC().Format("Jan06"))
	candidates := []string{day, month, "tbl_telemetry"}
	switch s.layout {
	case "daily":
		candidates = candidates[:1]
	case "monthly":
		candidates = candidates[1:2]
	case "base":
		candidates = candidates[2:]
	}
	key := strings.Join(candidates, ",")
	s.mu.Lock()
	cached := s.tables[key]
	s.mu.Unlock()
	if time.Now().Before(cached.until) {
		return cached.target, nil
	}
	for _, table := range candidates {
		rows, err := s.pool.Query(ctx, targetSQL, table)
		if err != nil {
			return target{}, err
		}
		columns := make(map[string]bool)
		var generatedID bool
		for rows.Next() {
			var column string
			var generated bool
			if err := rows.Scan(&column, &generated); err != nil {
				rows.Close()
				return target{}, err
			}
			columns[column] = true
			generatedID = generatedID || generated
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return target{}, err
		}
		if !generatedID {
			continue
		}
		t := target{name: table, columns: columns}
		s.mu.Lock()
		if len(s.tables) >= 4096 {
			clear(s.tables)
		}
		s.tables[key] = cachedTarget{t, time.Now().Add(time.Minute)}
		s.mu.Unlock()
		return t, nil
	}
	return target{}, fmt.Errorf("%w (%s)", ErrMissingTelemetry, key)
}

func (s *Store) InsertTelemetry(ctx context.Context, m model.Packet, svc Service) (string, error) {
	t, err := s.tableFor(ctx, m.Tracking.GPSTime, svc.UTCOffset)
	if err != nil {
		return "", err
	}
	sql, args, err := telemetryInsert(t, m, svc)
	if err != nil {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	// The base table has no unique GPS/service key in atltracking. Serialize
	// competing redeliveries before doing the insert's existence check.
	if _, err := tx.Exec(ctx, advisorySQL, fmt.Sprintf("%s:%d:%s", t.name, svc.ID, m.Tracking.GPSTime.UTC().Format(time.RFC3339Nano))); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		return "", err
	}
	return t.name, tx.Commit(ctx)
}

const advisorySQL = `SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1,0))`

func telemetryInsert(t target, m model.Packet, svc Service) (string, []any, error) {
	p := m.Tracking
	cols := []string{
		"sys_service_id", "gps_time", "sys_proc_time", "gps_validity", "gps_latitude", "latitude_direction",
		"gps_longitude", "longitude_direction", "gps_speed", "gps_orientation", "variation", "checksum",
		"i1", "i2", "i3", "i4", "i5", "i6", "i7", "i8", "i9", "i10", "i11", "i12", "i13", "i14", "i15", "tel_odometer",
		"mobile_country_code", "mobile_network_code", "location_area_code", "cell_id", "sys_msg_type",
		"firmware_version", "visible_satellite", "altitude", "address_from_device", "tank_capacity",
		"battery_voltage", "signal_strength", "tel_fuel",
	}
	// PostgreSQL expects timestamp without time zone. Put the intended IST wall
	// clock in the timestamp value explicitly, independent of server timezone.
	processed := time.Now().UTC().Add(330 * time.Minute)
	args := []any{
		svc.ID, p.GPSTime.UTC(), processed, "A", p.Latitude, p.LatDir, p.Longitude, p.LonDir, p.Speed, p.Orientation, "0", "None",
		p.MainPower, p.Ignition, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, p.AC, p.Odometer,
		p.MCC, p.MNC, p.LAC, "", 0, "0", 0, "0", "", "0",
		strconv.FormatFloat(p.Battery, 'f', -1, 64), strconv.Itoa(p.Signal), "0",
	}
	for _, col := range cols {
		if !t.columns[col] {
			return "", nil, fmt.Errorf("%w: %s missing %s", ErrMissingTelemetry, t.name, col)
		}
	}
	for _, field := range []struct {
		column string
		value  any
	}{
		{"specific_port", "1002"}, {"ac_status", p.AC}, {"data_status", p.Memory},
		{"battery_status", p.BatteryStatus}, {"signature", "ATL"},
	} {
		if t.columns[field.column] {
			cols = append(cols, field.column)
			args = append(args, field.value)
		}
	}
	if t.columns["raw_data"] {
		m.Raw = strings.ReplaceAll(m.Raw, "\x00", "")
		raw, err := json.Marshal(m)
		if err != nil {
			return "", nil, err
		}
		// PostgreSQL text and jsonb disallow NULs. Raw Kafka/files retain them.
		cols = append(cols, "raw_data")
		args = append(args, string(raw))
	}
	values := make([]string, len(args))
	for i := range values {
		values[i] = "$" + strconv.Itoa(i+1)
	}
	table := pgx.Identifier{"public", t.name}.Sanitize()
	sql := fmt.Sprintf(`INSERT INTO %s (%s) SELECT %s
		WHERE NOT EXISTS (SELECT 1 FROM %s WHERE sys_service_id=$1 AND gps_time=$2)
		ON CONFLICT DO NOTHING`, table, strings.Join(cols, ","), strings.Join(values, ","), table)
	return sql, args, nil
}

func Permanent(err error) (string, bool) {
	switch {
	case errors.Is(err, ErrUnknownIMEI):
		return "unknown_imei", true
	case errors.Is(err, ErrMissingTelemetry):
		return "telemetry_schema", true
	case errors.Is(err, ErrMissingEmergency):
		return "emergency_schema", true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") ||
		strings.HasPrefix(pgErr.Code, "23") || pgErr.Code == "42P01" || pgErr.Code == "42703") {
		return pgErr.Code, true
	}
	return "", false
}

func localStamp(t time.Time) time.Time {
	// config.IST specifies the wall clock rather than a database session offset.
	l := t.In(config.IST)
	return time.Date(l.Year(), l.Month(), l.Day(), l.Hour(), l.Minute(), l.Second(), l.Nanosecond(), time.UTC)
}
