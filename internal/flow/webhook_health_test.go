package flow

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"eventflow/internal/testinfra/testdb"
)

func sendNextWebhook(t *testing.T, s *Service) {
	t.Helper()
	job, err := s.claimWebhook(t.Context(), []string{})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.sendWebhook(t.Context(), job); err != nil {
		t.Fatal(err)
	}
}

func TestWebhookHealth(t *testing.T) {
	ctx := t.Context()
	db := testdb.New(t)
	s := &Service{DB: db}
	h := s.Handler(ctx, "project", "admin", 100)
	read := func(key string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest("GET", "/admin/webhooks/health", nil)
		req.Header.Set("X-API-Key", "project")
		req.Header.Set("X-Admin-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
		return w.Body.Bytes()
	}
	read("", 403)
	type hour struct {
		Bucket                            time.Time
		Delivered, Failed, Retries, Timed int
		Duration                          int `json:"duration_us"`
	}
	type snapshot struct {
		Queue struct {
			Failed, Pending int
			Overdue         int `json:"overdue_seconds"`
		}
		Hours []hour
	}
	health := func() snapshot {
		t.Helper()
		var v snapshot
		if err := json.Unmarshal(read("admin", 200), &v); err != nil {
			t.Fatal(err)
		}
		if len(v.Hours) != 24 || v.Hours[23].Bucket.Sub(v.Hours[0].Bucket) != 23*time.Hour {
			t.Fatal(v)
		}
		return v
	}
	if v := health(); v.Queue.Failed != 0 || v.Hours[23].Timed != 0 {
		t.Fatal(v)
	}
	_, err := db.Exec(ctx, `
 INSERT INTO events.webhook_hours VALUES (now()-interval '26 hours',500,20,50,570,12345);
 INSERT INTO events.subscriptions(source,type,target,destination,secret)
 VALUES ('app','*','receiver','http://receiver','example');
 INSERT INTO events.history(id,entity,topic,partition_key,envelope)
 SELECT gen_random_uuid(),n::text,'events.raw','cart','{}' FROM generate_series(1,5) n;
 INSERT INTO events.deliveries(subscription_id,event_id,status,attempts,due_at)
 SELECT s.id,h.id,'sending',1, now()+interval '30 seconds'
 FROM events.subscriptions s CROSS JOIN events.history h`)
	if err != nil {
		t.Fatal(err)
	}
	if v := health(); v.Queue.Pending != 5 || v.Queue.Overdue != 0 {
		t.Fatal(v)
	}
	for i, result := range []string{"delivered", "failed", "pending", "cancelled", "failed"} {
		var id string
		if err := db.QueryRow(ctx, `SELECT id FROM events.deliveries WHERE status='sending' LIMIT 1`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		var latency any = int64(2000)
		if i == 4 {
			latency = nil
		}
		// A late completion for an already finalized lease must not be counted twice.
		for range 2 {
			if _, err = db.Exec(ctx, finishWebhook, id, result, "result", 1, 1, latency); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err = db.Exec(ctx, "UPDATE events.deliveries SET due_at=now()-interval '45 seconds' WHERE status='pending'"); err != nil {
		t.Fatal(err)
	}
	v := health()
	if v.Queue.Failed != 2 || v.Queue.Pending != 1 || v.Queue.Overdue < 45 {
		t.Fatal(v.Queue)
	}
	var total hour
	for _, b := range v.Hours {
		total.Delivered += b.Delivered
		total.Failed += b.Failed
		total.Retries += b.Retries
		total.Timed += b.Timed
		total.Duration += b.Duration
	}
	if total != (hour{Delivered: 1, Failed: 2, Retries: 1, Timed: 3, Duration: 6000}) {
		t.Fatal(total)
	}
	if _, err = db.Exec(ctx, "UPDATE events.subscriptions SET disabled_at=now()"); err != nil {
		t.Fatal(err)
	}
	if health().Queue.Failed != 0 {
		t.Fatal("disabled subscription counted as replayable")
	}
}

func TestSlowReceiverDoesNotBlockOtherTargets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	var unblock sync.Once
	slow, fast := make(chan struct{}, 2), make(chan struct{}, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			slow <- struct{}{}
			<-release
		} else {
			fast <- struct{}{}
		}
		w.WriteHeader(204)
	}))
	defer receiver.Close()
	defer unblock.Do(func() { close(release) })
	defer cancel()
	s := &Service{DB: testdb.New(t), Targets: map[string]string{"slow": receiver.URL + "/slow", "fast": receiver.URL + "/fast"}}
	_, err := s.DB.Exec(ctx, `
 INSERT INTO events.subscriptions(source,type,target,destination,secret)
 SELECT 'app','*',name,$1::text||'/'||name,'test' FROM unnest(ARRAY['slow','fast']) AS name`, receiver.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.DB.Exec(ctx, `
 INSERT INTO events.history(id,entity,topic,partition_key,envelope)
 SELECT gen_random_uuid(),n::text,'events.raw','cart','{}' FROM generate_series(1,3) n;
 INSERT INTO events.deliveries(subscription_id,event_id,due_at)
 SELECT s.id,h.id,now()-interval '1 minute'+h.seq*interval '1 second'
 FROM events.history h JOIN events.subscriptions s ON s.target=CASE WHEN h.entity='3' THEN 'fast' ELSE 'slow' END`)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { defer close(stopped); s.webhooks(ctx) }()
	defer func() { unblock.Do(func() { close(release) }); cancel(); <-stopped }()
	for _, ch := range []chan struct{}{slow, fast} {
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatal("receiver blocked")
		}
	}
	var claimed int
	if err := s.DB.QueryRow(ctx, `SELECT count(*) FROM events.deliveries d JOIN events.subscriptions s ON d.subscription_id=s.id WHERE s.target='slow' AND d.status='sending'`).Scan(&claimed); err != nil || claimed != 1 {
		t.Fatal(claimed, err)
	}
	unblock.Do(func() { close(release) })
	until := time.Now().Add(3 * time.Second)
	for {
		var sent, measured int
		err = s.DB.QueryRow(ctx, `SELECT count(*),(SELECT coalesce(sum(timed),0) FROM events.webhook_hours) FROM events.deliveries WHERE status='delivered'`).Scan(&sent, &measured)
		if err != nil {
			t.Fatal(err)
		}
		if sent == 3 && measured == 3 {
			break
		}
		if time.Now().After(until) {
			t.Fatal(sent, measured)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
