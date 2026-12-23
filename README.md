# Goa Taximeter TCP Listener

The Go listener accepts AIS 140 device traffic on TCP port 1002. It appends packet bodies to date and IMEI log files and publishes them to Kafka. The PostgreSQL writer consumes parsed packets and writes valid telemetry to the existing `atltracking` database.

| Process | Responsibility |
| --- | --- |
| `cmd/listener` | TCP sessions, raw logs, ATL/ASPL and EPB decoding, device commands and responses |
| `cmd/pgwriter` | Resolves IMEIs, persists valid GPS data and supported EPB records, commits Kafka offsets |
| `cmd/alerter` | Writes EA/EPB panic and TT tilt alerts and handles configured push and SMS |

The layout, Kafka producer/consumer pattern, and pgwriter offset handling follow `16214_GoLang`. Device commands still run on packet receipt on the same TCP session, as required by the Goa listener. Regular queued commands use `tbl_send_command_log`. Each writer has its own Kafka consumer group.

## Start on Windows

Use Go 1.26.4 or later, a reachable Kafka broker, and the `atltracking` connection details shown in pgAdmin. Create `goa1002.raw`, `goa1002.telemetry`, and `goa1002.dlq` on your broker. Run [create-topics.sh](deploy/create-topics.sh) from WSL or Bash if your Kafka CLI is available there.

Set the environment in each PowerShell terminal used to launch a process.

```powershell
$env:POSTGRES_DSN_ATLTRACKING = 'postgres://postgres:YOUR_PASSWORD@127.0.0.1:5432/atltracking?sslmode=disable'
$env:KAFKA_BROKERS = 'localhost:9092'
$env:LOG_LEVEL = 'info'
```

URL-encode reserved characters in the DSN password. Start these in separate terminals from the project folder.

```powershell
go run ./cmd/pgwriter
go run ./cmd/listener
```

Run `go run ./cmd/alerter` in a third terminal for panic and tilt handling. Firebase and Infobip credentials enable outbound notifications. Active Panic settings, time windows and mobile contacts come from `atltracking`. The legacy email method never called SMTP.

To use the legacy log location, set `$env:PACKET_LOG_DIR = 'E:\ListenerData\GoaTaximeter\1002'` before starting the listener. By default, logs are written to `logs/<ddMMyyyy>/ReceivedData/<IMEI>.txt` with an IST date folder. Command responses also go to the same date folder's `res.txt`.

## Hercules test

1. In pgAdmin, find a test IMEI in `public.tbl_devices` with a matching `public.tbl_services.sys_device_id`. Replace `123456789012345` below with that IMEI. The sample date is 21 May 2026. Use a test device that can receive any commands pending in `tbl_send_command_log`.
2. In Hercules, open **TCP Client**, connect to `127.0.0.1:1002`, turn off HEX mode, and send this ASCII packet. CR/LF is accepted. The listener also accepts an undelimited packet after a brief idle interval.

```text
$ATL,1.0,NR,01,L,123456789012345,GA01AB1234,1,210526,104530,15.4909,N,73.8278,E,38.5,120,12,0,0,0,0,1,1,12.4,4.1,0,0,22,404,45,1234,0,0,0,0,0,0,0,0,0,0,0,0,0,01,0,0,15293.7,*
```

3. Check the IMEI file, then look for `packet persisted` in pgwriter output. It includes the service ID and table name to open in pgAdmin. The sample has GPS time `2026-05-21 10:45:30`, speed `38.5`, and odometer `15293.7`. The legacy protocol sends no acknowledgment for an ordinary GPS packet. Sending the same GPS time again for the same service leaves one telemetry row.

## PostgreSQL routing

Auto mode checks for a writable daily table using the service time zone, then the monthly table by packet GPS date, then `public.tbl_telemetry`. Set `TELEMETRY_LAYOUT` to `daily`, `monthly`, or `base` in pgwriter for strict routing. A table with no automatic ID assignment is skipped. Neither process creates or alters database objects.

The inspected `atltracking` database has `tbl_panicalert_log`, the Panic alert settings, and `tbl_send_command_log`. It has no equivalent table for the complete EPB record and no `vehicle_booking_master` or `vehicle_booking_device` relation. EPB packets still reach the raw log, Kafka and the panic consumer. The pgwriter retains the unsupported business record on `goa1002.dlq` with reason `emergency_schema`. Taximeter activation is unavailable on this schema. Startup reports these capabilities.

Run `go test ./...` for parser and framing checks. With `ATLTRACKING_SCHEMA_TEST_DSN` set, `go test ./internal/store -run TestAtltrackingQueries -v` validates query plans in a PostgreSQL read-only transaction.
