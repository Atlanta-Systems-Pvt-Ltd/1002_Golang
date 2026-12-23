// Package protocol decodes the Goa taximeter listener's comma-delimited packets.
package protocol

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/wiziot/goataximeter/internal/model"
)

func Classify(raw string) string {
	if len(raw) > 2 && raw[0] == '$' && digits(raw[1:3]) {
		return model.Response
	}
	if strings.Contains(raw, "EPB") {
		return model.Emergency
	}
	if strings.Contains(raw, "ATL") || strings.Contains(raw, "ASPL") {
		return model.Tracking
	}
	return model.Other
}

// IMEI is taken from the tracking field first. The legacy fallback searches
// for a numeric field of at least 13 characters on other device messages.
func IMEI(raw string) string {
	f := strings.Split(raw, ",")
	if Classify(raw) == model.Tracking && len(f) > 5 && IsIMEI(f[5]) {
		return f[5]
	}
	for _, field := range f {
		field = strings.ReplaceAll(field, "$", "")
		if IsIMEI(field) {
			return field
		}
	}
	return ""
}

func IsIMEI(s string) bool { return len(s) >= 13 && len(s) <= 30 && digits(s) }

func digits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

// TrackingPacket returns a separate warning for the legacy zero-odometer fallback.
func TrackingPacket(raw string) (*model.Position, error, error) {
	body, signature, ok := afterMarker(raw, "SEC", "ATL", "ASPL")
	if !ok {
		return nil, nil, errors.New("missing tracking marker")
	}
	f := strings.Split(body, ",")
	if len(f) < 45 || len(f[44]) < 2 {
		return nil, nil, errors.New("tracking packet is missing input/AC fields")
	}
	p := &model.Position{
		Signature: signature, Type: f[2], Memory: f[4], Validity: f[7],
		LatDir: f[11], LonDir: f[13], MCC: f[28], MNC: f[29], LAC: f[30],
		BatteryStatus: "1",
	}
	if len(f[8]) < 6 || len(f[9]) < 6 {
		return nil, nil, errors.New("invalid tracking date or time length")
	}
	var err error
	p.GPSTime, err = time.Parse("02012006 150405", f[8][:4]+"20"+f[8][4:6]+" "+f[9][:6])
	if err != nil {
		return nil, nil, fmt.Errorf("tracking time: %w", err)
	}
	for _, item := range []struct {
		field int
		dst   *float64
	}{
		{10, &p.Latitude}, {12, &p.Longitude}, {14, &p.Speed}, {15, &p.Orientation}, {24, &p.Battery},
	} {
		if item.field == 10 && strings.HasPrefix(f[10], "-") {
			*item.dst, err = negativeLatitude(f[10])
		} else {
			*item.dst, err = number(f[item.field])
		}
		if err != nil {
			return nil, nil, fmt.Errorf("tracking field %d: %w", item.field, err)
		}
	}
	for _, item := range []struct {
		name, value string
		dst         *int16
	}{
		{"main power", f[22], &p.MainPower}, {"ignition", f[21], &p.Ignition}, {"AC", f[44][1:2], &p.AC},
	} {
		v, err := strconv.ParseInt(strings.TrimSpace(item.value), 10, 16)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", item.name, err)
		}
		*item.dst = int16(v)
	}
	p.Signal, err = strconv.Atoi(strings.TrimSpace(f[27]))
	if err != nil {
		return nil, nil, fmt.Errorf("signal strength: %w", err)
	}
	if len(f) <= 47 {
		return p, errors.New("missing odometer"), nil
	}
	p.Odometer, err = number(f[47])
	if err != nil {
		p.Odometer = 0
	}
	return p, err, nil
}

func negativeLatitude(s string) (float64, error) {
	if len(s) <= 4 {
		return 0, nil
	}
	dot := strings.IndexByte(s, '.')
	if dot < 3 {
		return 0, errors.New("invalid negative latitude")
	}
	degrees, err := number(" " + s[1:dot-2])
	if err != nil {
		return 0, err
	}
	minutes, err := number(s[dot-2:])
	return -(degrees + minutes/60), err
}

func EmergencyPacket(raw string) (*model.EmergencyPosition, error) {
	body, _, _ := afterMarker(raw, "EPB")
	f := strings.Split(body, ",")
	if len(f) < 15 || len(f[4]) < 14 {
		return nil, errors.New("EPB packet is missing fields")
	}
	p := &model.EmergencyPosition{
		MessageType: f[1], Type: f[3], Validity: f[5], LatDir: f[7], LonDir: f[9],
		Provider: f[13], ReplyNumber: f[14],
	}
	var err error
	p.GPSTime, err = time.Parse("02012006150405", f[4][:14])
	if err != nil {
		return nil, fmt.Errorf("EPB time: %w", err)
	}
	for _, item := range []struct {
		field int
		dst   *float64
	}{
		{6, &p.Latitude}, {8, &p.Longitude}, {10, &p.Altitude}, {11, &p.Speed}, {12, &p.Distance},
	} {
		*item.dst, err = number(f[item.field])
		if err != nil {
			return nil, fmt.Errorf("EPB field %d: %w", item.field, err)
		}
	}
	return p, nil
}

func afterMarker(raw string, markers ...string) (string, string, bool) {
	for _, marker := range markers {
		if _, body, ok := strings.Cut(raw, marker); ok {
			return body, marker, true
		}
	}
	return "", "", false
}

func number(s string) (float64, error) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("non-finite number")
	}
	return v, nil
}
