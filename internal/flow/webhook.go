package flow

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

var webhookHTTP = &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// Claim a short lease without holding a database connection across HTTP.
// A crash after the POST can redeliver the same stable delivery ID.
const claimWebhook = `WITH candidate AS (
 SELECT d.id FROM events.deliveries d
 WHERE d.status IN ('pending','sending') AND due_at<=now()
 ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE events.deliveries d SET status='sending',attempts=d.attempts+1,
 due_at=now()+interval '30 seconds',updated_at=now()
FROM candidate c,events.subscriptions s,events.history h
WHERE d.id=c.id AND s.id=d.subscription_id AND h.id=d.event_id
RETURNING d.id::text,d.attempts,s.target,s.destination,s.secret,h.envelope,s.disabled_at IS NULL`

func (s *Service) deliverWebhook(ctx context.Context) (bool, error) {
	var id, target, url, key string
	var attempt int
	var body []byte
	var active bool
	err := s.DB.QueryRow(ctx, claimWebhook).Scan(&id, &attempt, &target, &url, &key, &body, &active)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	status, reason := "failed", "target unavailable"
	switch {
	case !active:
		status, reason = "cancelled", "subscription disabled"
	case attempt > 4:
		reason = "lease expired"
	case s.Targets[target] == url:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return false, errors.New("invalid webhook request")
		}
		timestamp := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(key))
		mac.Write([]byte(timestamp + "." + id + "."))
		mac.Write(body)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-EventFlow-Delivery", id)
		req.Header.Set("X-EventFlow-Timestamp", timestamp)
		req.Header.Set("X-EventFlow-Signature", hex.EncodeToString(mac.Sum(nil)))
		resp, err := webhookHTTP.Do(req)
		reason = "network error"
		retry := err != nil
		if err == nil {
			resp.Body.Close()
			code := resp.StatusCode
			reason = "HTTP " + strconv.Itoa(code)
			if code >= 200 && code < 300 {
				status = "delivered"
			}
			retry = code == 408 || code == 429 || code >= 500
		}
		if retry && attempt < 4 {
			status = "pending"
		}
	}
	delay := 1 << min(attempt-1, 3)
	_, err = s.DB.Exec(ctx, `UPDATE events.deliveries SET status=$2,last_result=$3,updated_at=now(),
 due_at=now()+make_interval(secs=>$4) WHERE id=$1 AND status='sending' AND attempts=$5`, id, status, reason, delay, attempt)
	return true, err
}

func (s *Service) webhooks(ctx context.Context) error {
	for ctx.Err() == nil {
		worked, err := s.deliverWebhook(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("webhook worker failed", "error", err)
		}
		if !worked || err != nil {
			wait(ctx, 500*time.Millisecond)
		}
	}
	return nil
}
