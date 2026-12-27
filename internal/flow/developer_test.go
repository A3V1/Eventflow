package flow

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"eventflow/internal/testinfra/testdb"
	"github.com/google/uuid"
)

func TestDeveloperConsole(t *testing.T) {
	s := &Service{}
	h := s.Handler(t.Context(), "demo", "admin", 100)
	for _, path := range []string{"/developers", "/developers/app.css", "/developers/app.js"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || w.Header().Get("Content-Security-Policy") == "" {
			t.Fatal(path, w.Code)
		}
	}
	targets, err := WebhookTargets(`{"red":{"orders":"https://example.com/hook"},"blue":{"other":"https://example.org"}}`, "red")
	if err != nil || len(targets) != 1 || targets["orders"] == "" {
		t.Fatal(targets, err)
	}
	if _, err := WebhookTargets(`{"default":{"bad":"file:///tmp/file"}}`, ""); err == nil {
		t.Fatal("invalid scheme accepted")
	}
}

func TestWebhookLifecycle(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	var signing atomic.Value
	var stable atomic.Value
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		id := r.Header.Get("X-EventFlow-Delivery")
		if !validID(id) || r.Method != "POST" {
			t.Error("missing id or wrong method")
		}
		if r.URL.Path == "/second" {
			w.WriteHeader(204)
			return
		}
		mac := hmac.New(sha256.New, []byte(signing.Load().(string)))
		mac.Write([]byte(r.Header.Get("X-EventFlow-Timestamp") + "." + id + "."))
		mac.Write(body)
		if hex.EncodeToString(mac.Sum(nil)) != r.Header.Get("X-EventFlow-Signature") {
			t.Error("bad signature")
		}
		if last := stable.Load(); last != nil && last != id {
			t.Error("changed id")
		}
		stable.Store(id)
		if calls.Add(1) <= 4 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	}))
	defer receiver.Close()
	s := &Service{Tenant: "red", DB: testdb.New(t), Targets: map[string]string{"first": receiver.URL, "second": receiver.URL + "/second"}}
	h := s.Handler(ctx, "project", "admin", 1000)
	call := func(method, path, body, key string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("X-API-Key", key)
		req.Header.Set("X-Admin-Key", "admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	create := func(path, body string) map[string]string {
		t.Helper()
		var result map[string]string
		if err := json.Unmarshal([]byte(call("POST", "/admin/"+path, body, "project", 201)), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	first := create("subscriptions", `{"source":"app","type":"order.created","target":"first"}`)
	signing.Store(first["secret"])
	create("subscriptions", `{"source":"app","type":"*","target":"second"}`)
	create("subscriptions", `{"source":"system","type":"order.created","target":"second"}`)
	call("POST", "/admin/subscriptions", `{"source":"app","type":"*","target":"http://elsewhere"}`, "project", 400)
	k := create("keys", `{"name":"test"}`)
	if strings.Contains(call("GET", "/admin/keys", "", "project", 200), k["key"]) || strings.Contains(call("GET", "/admin/subscriptions", "", "project", 200), first["secret"]) {
		t.Fatal("secret exposed")
	}
	call("GET", "/admin/keys", "", k["key"], 401)
	id := uuid.NewString()
	batch := `[{"id":"` + id + `","type":"order.created","entity_id":"cart","data":{}}]`
	for range 2 {
		call("POST", "/events", batch, k["key"], 202)
	}
	call("DELETE", "/admin/keys/"+k["id"], "", "project", 200)
	call("POST", "/events", batch, k["key"], 401)
	var body []byte
	if err := s.DB.QueryRow(ctx, "SELECT envelope FROM events.history WHERE id=$1", id).Scan(&body); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.apply(ctx, rawTopic, []delivery{{body: body}}); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		if _, err := s.DB.Exec(ctx, "UPDATE events.deliveries SET due_at=now()"); err != nil {
			t.Fatal(err)
		}
		sendNextWebhook(t, s)
	}
	var deliveries []struct{ Status string }
	if err := json.Unmarshal([]byte(call("GET", "/admin/deliveries", "", "project", 200)), &deliveries); err != nil || len(deliveries) != 2 || calls.Load() != 4 {
		t.Fatal(err, deliveries, calls.Load())
	}
	checkHealth := func(open, delivered, attempts int) {
		t.Helper()
		var snapshot struct {
			Queue struct{ Failed int }
			Hours []struct{ Delivered, Failed, Retries, Timed int }
		}
		if err := json.Unmarshal([]byte(call("GET", "/admin/webhooks/health", "", "project", 200)), &snapshot); err != nil {
			t.Fatal(err)
		}
		var successes, failures, retries, timed int
		for _, hour := range snapshot.Hours {
			successes += hour.Delivered
			failures += hour.Failed
			retries += hour.Retries
			timed += hour.Timed
		}
		if snapshot.Queue.Failed != open || successes != delivered || failures != 1 || retries != 3 || timed != attempts {
			t.Fatal(snapshot)
		}
	}
	checkHealth(1, 1, 5)
	path := "/admin/deliveries/" + stable.Load().(string) + "/replay"
	call("POST", path, "", "project", 200)
	sendNextWebhook(t, s)
	if calls.Load() != 5 {
		t.Fatal(calls.Load())
	}
	checkHealth(0, 2, 6)
	call("POST", path, "", "project", 404)
	call("DELETE", "/admin/subscriptions/"+first["id"], "", "project", 200)
}
