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
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

var webhookHTTP = &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// Claim a short lease without holding a database connection across HTTP.
// A crash after the POST can redeliver the same stable delivery ID.
const claimWebhook = `WITH candidate AS (
 SELECT d.id FROM events.deliveries d JOIN events.subscriptions sub ON sub.id=d.subscription_id
 WHERE d.status IN ('pending','sending') AND due_at<=now() AND NOT (sub.target=ANY($1::text[]))
 ORDER BY due_at, d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED
)
UPDATE events.deliveries d SET status='sending',attempts=d.attempts+1,
 due_at=now()+interval '30 seconds',updated_at=now()
FROM candidate c,events.subscriptions s,events.history h
WHERE d.id=c.id AND s.id=d.subscription_id AND h.id=d.event_id
RETURNING d.id::text,d.attempts,s.target,s.destination,s.secret,h.envelope,s.disabled_at IS NULL`

type webhookJob struct {
	id, target, url, key string
	attempt              int
	body                 []byte
	active               bool
}

func (s *Service) claimWebhook(ctx context.Context, busy []string) (webhookJob, error) {
	var job webhookJob
	err := s.DB.QueryRow(ctx, claimWebhook, busy).Scan(&job.id, &job.attempt, &job.target, &job.url, &job.key, &job.body, &job.active)
	return job, err
}

func (s *Service) sendWebhook(ctx context.Context, job webhookJob) error {
	id, target, url, key := job.id, job.target, job.url, job.key
	attempt, body := job.attempt, job.body
	var durationUS *int64
	status, reason := "failed", "target unavailable"
	switch {
	case !job.active:
		status, reason = "cancelled", "subscription disabled"
	case attempt > 4:
		reason = "lease expired"
	case s.Targets[target] == url:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return errors.New("invalid webhook request")
		}
		timestamp := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(key))
		mac.Write([]byte(timestamp + "." + id + "."))
		mac.Write(body)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-EventFlow-Delivery", id)
		req.Header.Set("X-EventFlow-Timestamp", timestamp)
		req.Header.Set("X-EventFlow-Signature", hex.EncodeToString(mac.Sum(nil)))
		start := time.Now()
		resp, err := webhookHTTP.Do(req)
		elapsed := time.Since(start)
		micros := elapsed.Microseconds()
		durationUS = &micros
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
		outcome := status
		if outcome == "pending" {
			outcome = "retry"
		}
		webhookHTTPDuration.WithLabelValues(s.Tenant, outcome).Observe(elapsed.Seconds())
	}
	delay := 1 << min(attempt-1, 3)
	_, err := s.DB.Exec(ctx, finishWebhook, id, status, reason, delay, attempt, durationUS)
	return err
}

// A slow destination can use one slot per tenant and publisher process.
// Only claim jobs that can start now, so no lease expires waiting in memory.
func (s *Service) webhooks(ctx context.Context) error {
	const slots = 4
	done := make(chan string, slots)
	busy := make(map[string]bool)
	var workers sync.WaitGroup
	defer workers.Wait()
	for ctx.Err() == nil {
		if len(busy) < slots {
			exclude := make([]string, 0, len(busy))
			for name := range busy {
				exclude = append(exclude, name)
			}
			job, err := s.claimWebhook(ctx, exclude)
			if err == nil {
				busy[job.target] = true
				workers.Go(func() {
					if err := s.sendWebhook(ctx, job); err != nil && ctx.Err() == nil {
						slog.Warn("webhook send failed", "error", err)
					}
					done <- job.target
				})
				continue
			}
			if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
				slog.Warn("webhook claim failed", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case target := <-done:
			delete(busy, target)
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil
}
