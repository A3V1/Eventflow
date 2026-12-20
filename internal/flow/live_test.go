package flow

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"eventflow/internal/testinfra/testdb"
	"github.com/alicebob/miniredis/v2"
	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
)

func dialOrders(t *testing.T, url, key string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, url+"/ws/orders", &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": {url}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.CloseNow() })
	if err = c.Write(ctx, websocket.MessageText, []byte(key)); err != nil {
		t.Fatal(err)
	}
	return c
}

func expectSocketClose(t *testing.T, c *websocket.Conn, code websocket.StatusCode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if _, _, err := c.Read(ctx); websocket.CloseStatus(err) != code {
		t.Fatalf("expected close %d, got %v", code, err)
	}
}

func TestLiveOrdersAccess(t *testing.T) {
	r := miniredis.RunT(t)
	s := &Service{Redis: NewCache(r.Addr()), DB: &pgxpool.Pool{}}
	defer s.Redis.Close()
	server := httptest.NewServer(s.Handler(t.Context(), "demo", "admin", 1))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, server.URL+"/ws/orders", &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": {"https://other.example"}},
	})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected cross-origin rejection, got %v %v", resp, err)
	}
	expectSocketClose(t, dialOrders(t, server.URL, "admin"), websocket.StatusPolicyViolation)
	if r.Exists("eventflow:quota") {
		t.Fatal("bad key consumed the shared request quota")
	}
	// Use the last token on a regular HTTP request. A socket must obey the same limit.
	req, _ := http.NewRequestWithContext(ctx, "POST", server.URL+"/orders", nil)
	req.Header.Set("X-API-Key", "demo")
	resp, err = server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatal(resp.StatusCode)
	}
	expectSocketClose(t, dialOrders(t, server.URL, "demo"), websocket.StatusTryAgainLater)
	if r.PubSubNumSub(changeChannel)[changeChannel] != 0 {
		t.Fatal("unauthorized or throttled connection opened a subscription")
	}
}

type liveView struct {
	Dashboard struct{ Stock, Total, Confirmed, Processed int }
	Orders    []Order
	Latest    *Order
	History   []Event
}

// A joining viewer or periodic refresh may produce another copy of an older
// snapshot. Wait for the expected commit without extending the deadline.
func readView(t *testing.T, c *websocket.Conn, total, processed int) liveView {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	for {
		kind, data, err := c.Read(ctx)
		if err != nil || kind != websocket.MessageText {
			t.Fatalf("waiting for %d orders and %d receipts: %v %v", total, processed, kind, err)
		}
		var v liveView
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.Dashboard.Total >= total && v.Dashboard.Processed >= processed {
			return v
		}
	}
}

func TestLiveOrdersAcrossRoles(t *testing.T) {
	r := miniredis.RunT(t)
	db := testdb.New(t)
	cache := NewCache(r.Addr())
	defer cache.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gateway := &Service{Redis: cache, DB: db}
	worker := &Service{Redis: cache, DB: db}
	go gateway.publishChanges(ctx)
	go worker.publishChanges(ctx)
	h := gateway.Handler(ctx, "demo", "admin", 200)
	server := httptest.NewServer(h)
	defer server.Close()
	a := dialOrders(t, server.URL, "demo")
	b := dialOrders(t, server.URL, "demo")
	for _, c := range []*websocket.Conn{a, b} {
		view := readView(t, c, 0, 0)
		if view.Latest != nil || len(view.Orders) != 0 || view.Dashboard.Stock != 100 {
			t.Fatalf("bad initial snapshot: %+v", view)
		}
	}
	if got := r.PubSubNumSub(changeChannel)[changeChannel]; got != 1 {
		t.Fatalf("two clients opened %d Redis subscriptions", got)
	}
	create := func(key string) {
		req := httptest.NewRequest("POST", "/orders", strings.NewReader(`{"sku":"flash","quantity":2}`))
		req.Header.Set("X-API-Key", "demo")
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 202 {
			t.Fatalf("checkout: %d %s", w.Code, w.Body)
		}
	}
	create("one")
	for _, c := range []*websocket.Conn{a, b} {
		view := readView(t, c, 1, 0)
		if view.Dashboard.Total != 1 || len(view.Orders) != 1 || view.Orders[0].Status != "pending" ||
			view.Latest == nil || view.Orders[0].ID != view.Latest.ID || len(view.History) != 1 {
			t.Fatalf("bad checkout snapshot: %+v", view)
		}
	}

	// Deliver the persisted commands one by one, independently of the gateway.
	for i, topic := range []string{inventoryTopic, paymentTopic, orderTopic, notifyTopic} {
		var body []byte
		if err := db.QueryRow(ctx, "SELECT envelope FROM events.history WHERE topic=$1", topic).Scan(&body); err != nil {
			t.Fatal(err)
		}
		if err := worker.apply(ctx, topic, []delivery{{body: body}}); err != nil {
			t.Fatal(err)
		}
		for _, c := range []*websocket.Conn{a, b} {
			v := readView(t, c, 1, i+1)
			if v.Dashboard.Stock != 98 || v.Dashboard.Processed != i+1 || v.Latest == nil || len(v.Orders) != 1 ||
				(i >= 2 && (v.Dashboard.Confirmed != 1 || v.Latest.Status != "confirmed" || v.Orders[0].Status != "confirmed")) {
				t.Fatalf("bad snapshot after %s: %+v", topic, v)
			}
		}
	}

	// A broken subscription forces HTTP fallback. Reopening must include writes
	// committed during the outage even when their hints were lost.
	r.Close()
	expectSocketClose(t, a, websocket.StatusTryAgainLater)
	expectSocketClose(t, b, websocket.StatusTryAgainLater)
	create("two")
	if err := r.Restart(); err != nil {
		t.Fatal(err)
	}
	c := dialOrders(t, server.URL, "demo")
	if v := readView(t, c, 2, 4); v.Dashboard.Total != 2 || v.Latest == nil || v.Latest.Status != "pending" {
		t.Fatalf("stale reconnect snapshot: %+v", v)
	}
	c.CloseNow()
	until := time.Now().Add(3 * time.Second)
	for r.PubSubNumSub(changeChannel)[changeChannel] > 0 {
		if time.Now().After(until) {
			t.Fatal("last disconnect did not release subscription")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
