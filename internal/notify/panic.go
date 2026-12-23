// Package notify provides the legacy panic notification channels.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Panic struct {
	http    *http.Client
	fcm     *fcmClient
	smsAuth string
	geocode string
}

func NewPanic(fcmCredentials, smsAuth, geocode string) (*Panic, error) {
	p := &Panic{http: &http.Client{Timeout: 5 * time.Second}, smsAuth: smsAuth, geocode: geocode}
	if fcmCredentials != "" {
		fcm, err := newFCMClient(fcmCredentials, p.http)
		if err != nil {
			return nil, err
		}
		p.fcm = fcm
	}
	return p, nil
}

func (p *Panic) PushEnabled() bool { return p.fcm != nil }
func (p *Panic) SMSEnabled() bool  { return p.smsAuth != "" }

func (p *Panic) Push(ctx context.Context, token, message string, android bool) error {
	return p.fcm.send(ctx, token, message, android)
}

func (p *Panic) SMS(ctx context.Context, mobile, message string) error {
	message = strings.NewReplacer("(", "", ")", "", "\\", "", "-", " ").Replace(message)
	payload, _ := json.Marshal(map[string]any{"from": "ATLNTA", "to": []string{"91" + mobile}, "text": message})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.infobip.com/sms/1/text/single", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", p.smsAuth)
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("SMS gateway returned %s", resp.Status)
	}
	return nil
}

func (p *Panic) Address(ctx context.Context, lat, lon float64) string {
	if p.geocode == "" {
		return "NA"
	}
	endpoint, err := url.Parse(p.geocode)
	if err != nil {
		return "NA"
	}
	q := endpoint.Query()
	q.Set("latitude", strconv.FormatFloat(lat, 'f', -1, 64))
	q.Set("longitude", strconv.FormatFloat(lon, 'f', -1, 64))
	endpoint.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return "NA"
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return "NA"
	}
	defer resp.Body.Close()
	text, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil || resp.StatusCode != http.StatusOK || len(text) == 0 {
		return "NA"
	}
	return strings.TrimSpace(string(text))
}
