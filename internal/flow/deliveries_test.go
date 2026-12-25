package flow

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"eventflow/internal/testinfra/testdb"
	"github.com/google/uuid"
)

func TestDeliveryHistory(t *testing.T) {
	ctx := t.Context()
	db := testdb.New(t)
	s := Service{DB: db, Tenant: "red"}
	h := s.Handler(ctx, "red-project", "red-admin", 200)
	// One older failure with a successful sibling, then 150 newer deliveries
	// sharing one timestamp. Pagination must handle ties and concurrent arrivals.
	_, err := db.Exec(ctx, `
 INSERT INTO events.subscriptions(source,type,target,destination,secret)
 VALUES ('app','*','audit','https://example.org','test'), ('app','*','email','https://example.com','test');
 INSERT INTO events.history(id,entity,topic,partition_key,envelope)
 SELECT gen_random_uuid(), n::text,'events.raw','cart','{}' FROM generate_series(0,150) n;
 INSERT INTO events.deliveries(subscription_id,event_id,status,created_at)
 SELECT s.id,h.id,CASE WHEN h.entity='0' AND s.target='audit' THEN 'failed' ELSE 'delivered' END,
 CASE WHEN h.entity='0' THEN now()-interval '1 day' ELSE now() END
 FROM events.history h CROSS JOIN events.subscriptions s WHERE h.entity='0' OR s.target='email'`)
	if err != nil {
		t.Fatal(err)
	}
	type delivery struct {
		ID             string
		Event          string `json:"event_id"`
		Target, Status string
		Active         bool
	}
	get := func(query string, want int) ([]delivery, string) {
		t.Helper()
		req := httptest.NewRequest("GET", "/admin/deliveries"+query, nil)
		req.Header.Set("X-API-Key", "red-project")
		req.Header.Set("X-Admin-Key", "red-admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s: got %d %s", query, w.Code, w.Body)
		}
		var page []delivery
		if want == 200 {
			if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || page == nil {
				t.Fatal(err, w.Body.String())
			}
		}
		return page, w.Header().Get("X-Next-Cursor")
	}
	for _, q := range []string{"?limit=0", "?limit=101", "?limit=abc", "?target=bad%20name", "?status=unknown", "?cursor=bad", "?event_id=bad"} {
		get(q, 400)
	}
	req := httptest.NewRequest("GET", "/admin/deliveries?status=failed", nil)
	req.Header.Set("X-API-Key", "red-project")
	req.Header.Set("X-Admin-Key", "blue-admin")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 403 {
		t.Fatal("wrong admin key accepted", w.Code)
	}
	first, cursor := get("", 200)
	if len(first) != 100 || cursor != first[99].ID {
		t.Fatal(len(first), cursor)
	}
	if _, err := db.Exec(ctx, `INSERT INTO events.deliveries(subscription_id,event_id,status)
 SELECT s.id,h.id,'delivered' FROM events.history h CROSS JOIN events.subscriptions s
 WHERE s.target='audit' AND h.entity='1'`); err != nil {
		t.Fatal(err)
	}
	second, next := get("?cursor="+cursor, 200)
	if len(second) != 52 || next != "" {
		t.Fatal(len(second), next)
	}
	seen := map[string]bool{}
	for _, item := range append(first, second...) {
		if seen[item.ID] {
			t.Fatal("duplicate", item.ID)
		}
		seen[item.ID] = true
	}
	failed, next := get("?status=failed&target=audit&limit=1", 200)
	if len(failed) != 1 || !failed[0].Active || failed[0].Target != "audit" || failed[0].Status != "failed" || next != "" || !seen[failed[0].ID] {
		t.Fatal(failed, next)
	}
	event := "?event_id=" + failed[0].Event
	if rows, _ := get(event+"&target=email&status=failed", 200); len(rows) != 0 {
		t.Fatal(rows)
	}
	if rows, _ := get("?cursor="+uuid.NewString(), 200); len(rows) != 0 {
		t.Fatal(rows)
	}
	req = httptest.NewRequest("POST", "/admin/deliveries/"+failed[0].ID+"/replay", nil)
	req.Header.Set("X-API-Key", "red-project")
	req.Header.Set("X-Admin-Key", "red-admin")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	siblings, _ := get(event, 200)
	if len(siblings) != 2 {
		t.Fatal(siblings)
	}
	for _, item := range siblings {
		if (item.Target == "audit" && item.Status != "pending") || (item.Target == "email" && item.Status != "delivered") {
			t.Fatal(item)
		}
	}
}
