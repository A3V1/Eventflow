package flow

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"eventflow/internal/testinfra/testdb"
	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
)

func TestTenantRateLimits(t *testing.T) {
	r := miniredis.RunT(t)
	cache := NewCache(r.Addr())
	defer cache.Close()
	for _, shared := range []bool{true, false} {
		a, b := &Service{Tenant: "red"}, &Service{Tenant: "blue"}
		if shared {
			a.Redis, b.Redis = cache, cache
		}
		h := Handler(t.Context(), []Account{{Service: a, Key: "a", Rate: 1}, {Service: b, Key: "b", Rate: 1}})
		for i, key := range []string{"bad", "a", "a", "b"} {
			req := httptest.NewRequest("POST", "/orders", nil)
			req.Header.Set("X-API-Key", key)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != []int{401, 400, 429, 400}[i] {
				t.Fatal(shared, key, w.Code)
			}
		}
	}
}

func TestTenantIsolation(t *testing.T) {
	cache := NewCache(miniredis.RunT(t).Addr())
	defer cache.Close()
	a := &Service{Tenant: "red", DB: testdb.New(t), Redis: cache}
	b := &Service{Tenant: "blue", DB: testdb.New(t), Redis: cache}
	accounts := []Account{{a, "a", "aa", 100, 100}, {b, "b", "bb", 100, 100}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	h := Handler(ctx, accounts)
	call := func(key, admin, method, path, body string, status int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("X-API-Key", key)
		req.Header.Set("X-Admin-Key", admin)
		req.Header.Set("Idempotency-Key", "same")
		req.Header.Set("X-Tenant-ID", "red")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", key, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	var order Order
	if err := json.Unmarshal([]byte(call("a", "", "POST", "/orders", `{"sku":"flash","quantity":1}`, 202)), &order); err != nil {
		t.Fatal(err)
	}
	call("b", "", "POST", "/orders", `{"sku":"flash","quantity":2}`, 202)
	path := "/orders/" + order.ID
	call("a", "", "GET", path, "", 200)
	call("b", "", "GET", path, "", 404)
	call("b", "", "POST", path+"/cancel", "", 404)
	call("b", "aa", "GET", "/admin/failures", "", 403)
	id := uuid.NewString()
	body := `[{"id":"` + id + `","entity_id":"flash","type":"view","data":{}}]`
	call("a", "", "POST", "/events", body, 202)
	call("b", "bb", "POST", "/admin/events/"+id+"/replay", "", 404)
	call("b", "", "POST", "/events", body, 202)
	server := httptest.NewServer(h)
	defer server.Close()
	for _, key := range []string{"a", "b"} {
		socket := dialOrders(t, server.URL, key)
		_, msg, err := socket.Read(ctx)
		if err != nil || strings.Contains(string(msg), order.ID) != (key == "a") {
			t.Fatal(key, err, string(msg))
		}
		socket.CloseNow()
	}
	var used int64
	if err := a.DB.QueryRow(ctx, "SELECT used FROM events.request_usage").Scan(&used); err != nil || used != 4 {
		t.Fatal(used, err)
	}
	accounts[0].Daily = used
	h = Handler(ctx, accounts)
	call("a", "", "GET", "/dashboard", "", 429)
	call("b", "", "GET", "/dashboard", "", 200)
}
