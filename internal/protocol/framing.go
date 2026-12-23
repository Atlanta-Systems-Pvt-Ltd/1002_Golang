package protocol

import (
	"errors"
	"io"
	"net"
	"strings"
	"time"
)

const MaxPacket = 40960000

// Read uses line terminators and recognized packet starts when present.
// Older devices may omit the line ending. The inter-read deadline lets a
// complete packet reach the handler while that connection stays open.
func Read(conn net.Conn, handle func(string)) error {
	const quiet = 200 * time.Millisecond
	var pending []byte
	chunk := make([]byte, 16*1024)
	deliver := func(data []byte) {
		if raw := strings.TrimSpace(string(data)); raw != "" {
			handle(raw)
		}
	}
	for {
		var deadline time.Time
		if len(pending) != 0 {
			deadline = time.Now().Add(quiet)
		}
		if err := conn.SetReadDeadline(deadline); err != nil {
			if errors.Is(err, io.ErrClosedPipe) {
				deliver(pending)
				return nil
			}
			return err
		}
		n, err := conn.Read(chunk)
		if n != 0 {
			start := max(0, len(pending)-16)
			pending = append(pending, chunk[:n]...)
			for i := start; i < len(pending); i++ {
				if pending[i] == '\r' || pending[i] == '\n' {
					deliver(pending[:i])
					pending = pending[i+1:]
					i = -1
				} else if i > 0 && packetStart(pending[i:]) {
					deliver(pending[:i])
					pending = pending[i:]
					i = 0
				}
			}
			if len(pending) > MaxPacket {
				return errors.New("packet exceeded listener limit")
			}
		}
		if err == nil {
			continue
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			deliver(pending)
			pending = nil
			continue
		}
		if errors.Is(err, io.EOF) {
			deliver(pending)
			return nil
		}
		return err
	}
}

func packetStart(b []byte) bool {
	if len(b) < 4 || b[0] != '$' {
		return false
	}
	switch string(b[1:4]) {
	case "ATL":
		return len(b) > 4 && b[4] == ',' // excludes ATLOBD/ATLDTC
	case "ASP":
		return len(b) > 5 && b[4] == 'L' && b[5] == ','
	case "SEC", "EPB":
		return len(b) > 4 && b[4] == ','
	default:
		return digits(string(b[1:3])) &&
			len(b) > 16 && IsIMEI(string(b[1:16])) && b[16] == ','
	}
}
