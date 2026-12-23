package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/wiziot/goataximeter/internal/model"
)

// This opt-in check binds values and plans statements against the real
// database in a read-only transaction. EXPLAIN never executes the writes.
func TestAtltrackingQueries(t *testing.T) {
	dsn := os.Getenv("ATLTRACKING_SCHEMA_TEST_DSN")
	if dsn == "" {
		t.Skip("set ATLTRACKING_SCHEMA_TEST_DSN to verify against atltracking")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := New(ctx, dsn, "base")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	explain := func(query string, args ...any) {
		t.Helper()
		rows, err := tx.Query(ctx, "EXPLAIN "+query, args...)
		if err != nil {
			t.Fatalf("plan %s: %v", query, err)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("plan %s: %v", query, err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	explain(resolveSQL, "000000000000000")
	explain(pendingSQL, "000000000000000")
	explain(markSentSQL, 1, now)
	explain(responseSQL, 1, "test response", now)
	explain(panicSettingsSQL, 1, 1)
	explain(pushTokensSQL, 1)
	explain(panicLogSQL, 1, now, "test panic", (*float64)(nil), (*float64)(nil))
	if db.BookingAvailable {
		explain(pendingBookingSQL, "000000000000000")
		explain(bookingSentSQL, 1, now)
		explain(bookingResponseSQL, 1, now)
	}
	if db.EmergencyAvailable {
		explain(emergencySQL, "EPB", 1, "EA", now, "A", 15.5, "N", 73.8, "E", 0.0, 0.0, 0.0, "test", "1")
	}
	rows, err := tx.Query(ctx, `
		SELECT c.relname,a.attname,a.atthasdef OR a.attidentity<>''
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
		JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
		WHERE n.nspname='public' AND c.relkind IN ('r','p')
		  AND c.relname ~ '^tbl_telemetry($|_[a-z]{3}[0-9]{2}$|_[0-9]{8}$)'
		  AND a.attnum>0 AND NOT a.attisdropped`)
	if err != nil {
		t.Fatal(err)
	}
	tables := make(map[string]target)
	hasID := make(map[string]bool)
	for rows.Next() {
		var table, column string
		var generated bool
		if err := rows.Scan(&table, &column, &generated); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if _, ok := tables[table]; !ok {
			tables[table] = target{table, make(map[string]bool)}
		}
		tables[table].columns[column] = true
		if column == "id" {
			hasID[table] = generated
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !hasID["tbl_telemetry"] {
		t.Fatal("base telemetry table has no generated id")
	}
	m := model.Packet{Tracking: &model.Position{GPSTime: now}}
	for table, target := range tables {
		if !hasID[table] {
			t.Logf("skipped %s: no id default or identity", table)
			continue
		}
		query, args, err := telemetryInsert(target, m, Service{ID: 1})
		if err != nil {
			t.Fatal(err)
		}
		explain(query, args...)
		t.Logf("verified %s", table)
	}
	t.Logf("optional relations: booking=%v emergency=%v", db.BookingAvailable, db.EmergencyAvailable)
}
