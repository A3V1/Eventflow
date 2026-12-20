package flow

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

const changeChannel = "eventflow:changes"

// Each role publishes at most one hint per tick, outside the transaction and
// request paths. A missed hint is repaired by the next full snapshot.
func (s *Service) publishChanges(ctx context.Context) error {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			if s.changed.Swap(false) {
				s.cache.run(ctx, func() error {
					return s.Redis.Publish(ctx, changeChannel, "changed").Err()
				})
			}
		}
	}
}

// Keep long-lived sockets out of the gateway's short-lived HTTP request pool.
// The browser sends its API key as the first text message, never in the URL.
func (s *Service) liveOrders(ctx context.Context, key string, quota *limiter) http.HandlerFunc {
	slots := make(chan struct{}, 64)
	feed := orderFeed{join: make(chan chan []byte), leave: make(chan chan []byte)}
	var start sync.Once
	return func(w http.ResponseWriter, r *http.Request) {
		if s.Redis == nil || s.DB == nil || ctx.Err() != nil {
			fail(w, 503, "live updates unavailable")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(w, 503, "live connections full")
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(4096)
		auth, cancel := context.WithTimeout(ctx, 5*time.Second)
		kind, input, err := conn.Read(auth)
		cancel()
		if err != nil {
			return
		}
		if kind != websocket.MessageText || subtle.ConstantTimeCompare(input, []byte(key)) != 1 {
			conn.Close(websocket.StatusPolicyViolation, "unauthorized")
			return
		}
		if !quota.allow(ctx, s) {
			conn.Close(websocket.StatusTryAgainLater, "rate limit exceeded")
			return
		}
		start.Do(func() { go feed.run(ctx, s) })
		client := conn.CloseRead(ctx)
		messages := make(chan []byte, 1)
		select {
		case feed.join <- messages:
			liveClients.Inc()
			defer liveClients.Dec()
			defer func() {
				select {
				case feed.leave <- messages:
				case <-ctx.Done():
				}
			}()
		case <-client.Done():
			return
		}
		for {
			select {
			case <-client.Done():
				return
			case data, ok := <-messages:
				if !ok {
					conn.Close(websocket.StatusTryAgainLater, "live updates unavailable")
					return
				}
				write, cancel := context.WithTimeout(client, 3*time.Second)
				err := conn.Write(write, websocket.MessageText, data)
				cancel()
				if err != nil {
					return
				}
			}
		}
	}
}

// A single query gives every viewer the same committed dashboard and first
// page of orders. Never include admin-only failure records in this stream.
const liveSnapshot = `WITH latest AS (
 SELECT id FROM sales.checkouts ORDER BY created_at DESC,id DESC LIMIT 1
)
SELECT jsonb_build_object(
 'dashboard', (` + dashboardView + `),
 'orders', (` + orderList + `),
 'latest', (` + orderDetails + `(SELECT id FROM latest)),
 'history', (` + orderHistory + `(SELECT id::text FROM latest))
)`

type orderFeed struct {
	join, leave chan chan []byte
}

func (f *orderFeed) run(ctx context.Context, s *Service) {
	for {
		select {
		case <-ctx.Done():
			return
		case first := <-f.join:
			f.session(ctx, s, first)
		case <-f.leave: // A client from a failed session has finished closing.
		}
	}
}

// Hold one Redis subscription per gateway only while there are viewers.
// Never relay a Pub/Sub payload to a client. Redis only wakes the SQL reader.
func (f *orderFeed) session(ctx context.Context, s *Service, first chan []byte) {
	viewers := map[chan []byte]bool{first: true}
	defer func() {
		for ch := range viewers {
			close(ch)
		}
	}()
	sub := s.Redis.Subscribe(ctx, changeChannel)
	defer sub.Close()
	if _, err := sub.ReceiveTimeout(ctx, 2*time.Second); err != nil {
		return
	}
	changes := make(chan struct{}, 1)
	go listenChanges(ctx, sub, changes)

	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var last time.Time
	refresh := true
	for len(viewers) > 0 {
		select {
		case <-ctx.Done():
			return
		case ch := <-f.join:
			viewers[ch] = true
			refresh = true
		case ch := <-f.leave:
			delete(viewers, ch)
		case _, ok := <-changes:
			if !ok {
				return
			}
			refresh = true
		case <-tick.C:
			if !refresh && time.Since(last) < 15*time.Second {
				continue
			}
			query, cancel := context.WithTimeout(ctx, 3*time.Second)
			var data []byte
			err := s.DB.QueryRow(query, liveSnapshot, "", "", "", 25, 0).Scan(&data)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("live snapshot unavailable", "error", err)
				}
				return
			}
			liveSnapshots.Inc()
			refresh, last = false, time.Now()
			for ch := range viewers {
				// Replace a stale queued snapshot without blocking other tabs.
				select {
				case <-ch:
				default:
				}
				ch <- data
			}
		}
	}
}

func listenChanges(ctx context.Context, sub *redis.PubSub, changes chan struct{}) {
	defer close(changes)
	for {
		if _, err := sub.ReceiveMessage(ctx); err != nil {
			return
		}
		select {
		case changes <- struct{}{}:
		default:
		}
	}
}
