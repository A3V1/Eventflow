// Package eventflow publishes application events and verifies webhook deliveries.
package eventflow

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	APIKey  string
}

type Event struct {
	ID       string         `json:"id"`
	EntityID string         `json:"entity_id"`
	Type     string         `json:"type"`
	Data     map[string]any `json:"data"`
}

// NewEvent assigns a UUID once. Reuse the same event when retrying Publish.
func NewEvent(entity, kind string, data map[string]any) (Event, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return Event{}, err
	}
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	id := fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
	if data == nil {
		data = map[string]any{}
	}
	return Event{id, entity, kind, data}, nil
}

var transport = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// Publish returns when the gateway has accepted the batch for processing.
func (c Client) Publish(ctx context.Context, events ...Event) error {
	if len(events) < 1 || len(events) > 100 {
		return errors.New("expected 1 to 100 events")
	}
	body, err := json.Marshal(events)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(c.BaseURL, "/")+"/events", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.APIKey)
	req.Header.Set("Content-Type", "application/json")
	res, err := transport.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 202 {
		return fmt.Errorf("eventflow: %s", res.Status)
	}
	var receipt struct{ Accepted int }
	if err = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&receipt); err != nil {
		return err
	}
	if receipt.Accepted != len(events) {
		return errors.New("unexpected receipt count")
	}
	return nil
}

// Verify validates the raw POST body and a five-minute clock window.
// Record X-EventFlow-Delivery durably to deduplicate valid retries.
func Verify(secret string, headers http.Header, body []byte) bool {
	id, ts := headers.Get("X-EventFlow-Delivery"), headers.Get("X-EventFlow-Timestamp")
	seconds, err := strconv.ParseInt(ts, 10, 64)
	now := time.Now().Unix()
	if err != nil || seconds < now-300 || seconds > now+300 || len(id) != 36 || secret == "" {
		return false
	}
	signature, err := hex.DecodeString(headers.Get("X-EventFlow-Signature"))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + id + "."))
	mac.Write(body)
	return hmac.Equal(signature, mac.Sum(nil))
}
