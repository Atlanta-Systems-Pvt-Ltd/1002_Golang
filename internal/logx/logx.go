// Package logx builds the logger shared by the pipeline binaries.
//
// The services log to stdout, which systemd forwards to the journal and to
// /var/log/syslog. At Info, the listener and pgwriter wrote one line per packet
// and per row; with 16802 carrying real traffic that was most of a 10 GB syslog
// in two days. So the default is Warn: only failures that somebody has to act on
// are written. LOG_LEVEL=info (or debug) brings the per-event lines back while
// troubleshooting.
package logx

import (
	"log/slog"
	"os"
	"strings"
)

// New returns a text logger at the level named by LOG_LEVEL (debug, info, warn,
// error), defaulting to warn when it is unset or unrecognised.
func New() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: Level(os.Getenv("LOG_LEVEL"))}))
}

// Level parses a LOG_LEVEL value.
func Level(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "error":
		return slog.LevelError
	default:
		return slog.LevelWarn
	}
}
