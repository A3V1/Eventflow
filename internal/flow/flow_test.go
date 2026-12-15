package flow_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"eventflow/internal/flow"
	"eventflow/internal/testinfra"
	"eventflow/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"golang.org/x/sync/errgroup"
)

func request(h http.Handler, method, path, key, body string, admin bool) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("X-API-Key", "demo")
	r.Header.Set("Idempotency-Key", key)
	if admin {
		r.Header.Set("X-Admin-Key", "secret")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestAuthValidationAndLimit(t *testing.T) {
	s := flow.Service{}
	h := s.Handler("demo", "secret", 100)
	for _, path := range []string{"/", "/dashboard.js", "/dashboard.css", "/dashboard", "/orders"} {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("GET", path, nil))
		want := 200
		if path == "/dashboard" || path == "/orders" {
			want = 401
		}
		if r.Code != want {
			t.Errorf("%s: got %d want %d", path, r.Code, want)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/products/flash", nil))
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
	if request(h, "GET", "/admin/failures", "", "", false).Code != 403 {
		t.Fatal("missing admin key accepted")
	}
	for _, body := range []string{`{}`, `{"sku":"flash","quantity":0}`, `{"sku":"flash","quantity":1,"payment":"other"}`, `{"sku":"flash","quantity":1,"extra":0}`} {
		if request(h, "POST", "/orders", "test", body, false).Code != 400 {
			t.Fatal(body)
		}
	}
	if request(h, "POST", "/events", "", `[{"type":"x"}]`, false).Code != 400 {
		t.Fatal("invalid event accepted")
	}
	r, stop, err := testinfra.Redis()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	s.Redis = flow.NewCache(r.Addr())
	defer s.Redis.Close()
	for _, want := range []int{400, 429} {
		// Separate gateway instances share the Redis bucket.
		h = s.Handler("demo", "secret", 1)
		if got := request(h, "POST", "/orders", "", "", false).Code; got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
}

// Isolate history and consumer state from the synchronous test package.
func database(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL with CREATEDB privileges")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	root, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	name := "flowtest_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = root.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := root.Exec(ctx, "DROP DATABASE "+name); err != nil {
			t.Error(err)
		}
	})
	dbcfg := cfg.Copy()
	dbcfg.ConnConfig.Database = name
	db, err := pgxpool.NewWithConfig(ctx, dbcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err = migrations.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestDistributedFlashSale(t *testing.T) {
	db := database(t)
	spans := tracetest.NewSpanRecorder()
	original := otel.GetTracerProvider()
	provider := sdk.NewTracerProvider(sdk.WithSpanProcessor(spans))
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(original)
	defer provider.Shutdown(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	broker, err := testinfra.Kafka()
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	r, stop, err := testinfra.Redis()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	cache := flow.NewCache(r.Addr())
	defer cache.Close()
	s := flow.Service{DB: db, Redis: cache, Brokers: broker.ListenAddrs()}
	h := s.Handler("demo", "secret", 1000)
	must := func(method, path, key, body string, want int) string {
		t.Helper()
		w := request(h, method, path, key, body, true)
		if w.Code != want {
			t.Fatalf("%s %s got %d want %d %s", method, path, w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	count := func(sql string) int {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, sql).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	eventually := func(sql string, want int) {
		t.Helper()
		until := time.Now().Add(15 * time.Second)
		for {
			got := count(sql)
			if got == want {
				return
			}
			if time.Now().After(until) {
				t.Fatalf("%s got %d want %d", sql, got, want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	stock := "SELECT stock FROM inventory.products WHERE sku='flash'"
	if _, err = db.Exec(ctx, "UPDATE inventory.products SET stock=5 WHERE sku='flash'"); err != nil {
		t.Fatal(err)
	}
	const body = `{"sku":"flash","quantity":1}`
	// Before the broker starts, accepted orders must already have an outbox entry.
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := request(h, "POST", "/orders", fmt.Sprint(i%20), body, false)
			if w.Code != 202 && w.Code != 200 {
				t.Error(w.Code, w.Body.String())
			}
		}()
	}
	wg.Wait()
	if count("SELECT count(*) FROM events.outbox") != 20 || count(stock) != 5 {
		t.Fatal("incorrect admission or duplicate")
	}
	must("POST", "/orders", "1", `{"sku":"flash","quantity":2}`, 409)
	must("GET", "/products/flash", "", "", 200)
	if !r.Exists("product:flash") {
		t.Fatal("cache miss")
	}
	g, workers := errgroup.WithContext(ctx)
	defer func() {
		cancel()
		if err := g.Wait(); err != nil {
			t.Error(err)
		}
	}()
	// Lose the inventory generation after SQL commits. A new member must
	// replay from the previous offset without reserving stock twice.
	rejoined := make(chan struct{})
	var firstMember string
	broker.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
		commit := req.(*kmsg.OffsetCommitRequest)
		if commit.Group != "eventflow-v1-inventory" {
			return nil, nil, false
		}
		if firstMember != "" {
			if firstMember != commit.MemberID {
				broker.DropControl()
				close(rejoined)
			}
			return nil, nil, false
		}
		firstMember = commit.MemberID
		broker.KeepControl()
		resp := commit.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, topic := range commit.Topics {
			out := kmsg.OffsetCommitResponseTopic{Topic: topic.Topic, TopicID: topic.TopicID}
			for _, p := range topic.Partitions {
				out.Partitions = append(out.Partitions, kmsg.OffsetCommitResponseTopicPartition{
					Partition: p.Partition, ErrorCode: kerr.IllegalGeneration.Code,
				})
			}
			resp.Topics = append(resp.Topics, out)
		}
		return resp, nil, true
	})
	for role := range flow.Consumers {
		g.Go(func() error { return s.Consume(workers, role) })
	}
	g.Go(func() error { return s.Publish(workers) })
	select {
	case <-rejoined:
	case <-time.After(15 * time.Second):
		t.Fatal("inventory did not rejoin after a rejected commit")
	case <-workers.Done():
		t.Fatal("worker exited after a rejected commit")
	}
	eventually("SELECT count(*) FROM messaging.notifications", 20)
	var snap struct{ Total, Confirmed, Stock, Processed int }
	if err = json.Unmarshal([]byte(must("GET", "/dashboard", "", "", 200)), &snap); err != nil || snap.Total != 20 || snap.Confirmed != 5 || snap.Stock != 0 || snap.Processed < 20 {
		t.Fatal("bad dashboard snapshot", snap, err)
	}
	var listed []flow.Order
	if err = json.Unmarshal([]byte(must("GET", "/orders?status=confirmed", "", "", 200)), &listed); err != nil || len(listed) != 5 {
		t.Fatal("bad order filter", err)
	}
	if !strings.Contains(must("GET", "/orders?search="+listed[0].ID, "", "", 200), listed[0].ID) {
		t.Fatal("missing order")
	}
	must("GET", "/orders?offset=-1", "", "", 400)
	// Confirm context propagation through the outbox and every consumer hop.
	traces := map[string]map[string]bool{}
	for _, span := range spans.Ended() {
		id := span.SpanContext().TraceID().String()
		if traces[id] == nil {
			traces[id] = map[string]bool{}
		}
		traces[id][span.Name()] = true
	}
	complete := false
	for _, names := range traces {
		if names["HTTP POST /orders"] && names["publish inventory.commands"] && names["inventory consume"] &&
			names["publish payments.commands"] && names["payment consume"] && names["publish orders.events"] &&
			names["order consume"] && names["publish notifications.events"] && names["notification consume"] {
			complete = true
		}
	}
	if !complete {
		t.Fatal("no end-to-end trace for a confirmed order")
	}
	if count(stock) != 0 || count("SELECT count(*) FROM billing.payments") != 5 ||
		count("SELECT count(*) FROM sales.checkouts WHERE status='confirmed'") != 5 ||
		count("SELECT count(*) FROM sales.checkouts WHERE reason='out_of_stock'") != 15 {
		t.Fatal("overselling or unaccounted order")
	}
	var product struct{ Stock int }
	if err = json.Unmarshal([]byte(must("GET", "/products/flash", "", "", 200)), &product); err != nil || product.Stock != 0 {
		t.Fatal("stale stock", err)
	}
	var ids []string
	if err = db.QueryRow(ctx, "SELECT array_agg(id::text) FROM sales.checkouts WHERE status='confirmed'").Scan(&ids); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		must("POST", "/orders/"+id+"/cancel", "", "", 202)
		must("POST", "/orders/"+id+"/cancel", "", "", 202)
	}
	eventually("SELECT count(*) FROM messaging.notifications", 25)
	if count(stock) != 5 || count("SELECT count(*) FROM billing.payments WHERE state='refunded'") != 5 {
		t.Fatal("refund or stock mismatch")
	}
	create := func(mode string) string {
		var o flow.Order
		data := must("POST", "/orders", mode, fmt.Sprintf(`{"sku":"flash","quantity":2,"payment":"%s"}`, mode), 202)
		if err := json.Unmarshal([]byte(data), &o); err != nil {
			t.Fatal(err)
		}
		return o.ID
	}
	declined := create("decline")
	eventually("SELECT count(*) FROM sales.checkouts WHERE reason='payment_declined'", 1)
	if count(stock) != 5 {
		t.Fatal("stock not restored")
	}
	if !strings.Contains(must("GET", "/orders/"+declined+"/events", "", "", 200), "inventory.released") {
		t.Fatal("missing compensation event")
	}
	id := create("timeout")
	eventually("SELECT count(*) FROM events.failures", 1)
	if count(stock) != 3 {
		t.Fatal("missing reservation")
	}
	var failures []struct {
		EventID string `json:"event_id"`
	}
	if err = json.Unmarshal([]byte(must("GET", "/admin/failures", "", "", 200)), &failures); err != nil || len(failures) != 1 || failures[0].EventID == "" {
		t.Fatal("no replayable failure", err)
	}
	path := "/admin/events/" + failures[0].EventID + "/replay"
	must("POST", path, "", "", 202)
	eventually("SELECT count(*) FROM sales.checkouts WHERE status='confirmed'", 1)
	must("POST", path, "", "", 202)
	eventually("SELECT count(*) FROM events.outbox", 0)
	eventually("SELECT count(*) FROM messaging.notifications", 27)
	if count("SELECT count(*) FROM events.failures WHERE resolved_at IS NULL") != 0 || count("SELECT count(*) FROM billing.payments") != 7 || count(stock) != 3 {
		t.Fatal("recovery mismatch")
	}
	if !strings.Contains(must("GET", "/orders/"+id, "", "", 200), "authorized") {
		t.Fatal("payment query")
	}
	raw := uuid.NewString()
	batch := fmt.Sprintf(`[{"id":"%s","entity_id":"sku1","type":"view","data":{"a":1}}]`, raw)
	must("POST", "/events", "", batch, 202)
	must("POST", "/events", "", batch, 202)
	must("POST", "/events", "", strings.Replace(batch, "sku1", "sku2", 1), 409)
	eventually("SELECT count(*) FROM events.history h JOIN events.processed p ON h.id=p.event_id WHERE h.topic='events.raw'", 1)
	if !strings.Contains(must("GET", "/events/"+raw, "", "", 200), "sku1") {
		t.Fatal("raw event missing")
	}
	cache.Close()
	must("GET", "/products/flash", "", "", 200)
}
