package flow_test

import (
	"context"
	"testing"
	"time"

	"eventflow/internal/flow"
	"eventflow/internal/testinfra"
	"eventflow/internal/testinfra/testdb"
	"golang.org/x/sync/errgroup"
)

func TestTenantWorkers(t *testing.T) {
	broker, err := testinfra.Kafka()
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	lifetime, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	group, ctx := errgroup.WithContext(lifetime)
	defer func() {
		cancel()
		if err := group.Wait(); err != nil {
			t.Error(err)
		}
	}()
	services := []*flow.Service{
		{Tenant: "red", DB: testdb.New(t), Brokers: broker.ListenAddrs()},
		{Tenant: "blue", DB: testdb.New(t), Brokers: broker.ListenAddrs()},
	}
	for _, s := range services {
		if err := s.Provision(ctx); err != nil {
			t.Fatal(err)
		}
		group.Go(func() error { return s.Publish(ctx) })
		group.Go(func() error { return s.Monitor(ctx) })
		for role := range flow.Consumers {
			group.Go(func() error { return s.Consume(ctx, role) })
		}
	}
	for i, s := range services {
		body := []string{`{"sku":"flash","quantity":1}`, `{"sku":"flash","quantity":2}`}[i]
		w := request(s.Handler(ctx, "demo", "secret", 100), "POST", "/orders", "shared", body, false)
		if w.Code != 202 {
			t.Fatal(w.Body.String())
		}
	}
	for i, s := range services {
		for {
			var stock, confirmed, failed int
			err := s.DB.QueryRow(ctx, `SELECT stock,(SELECT count(*) FROM sales.checkouts WHERE status='confirmed'),
 (SELECT count(*) FROM events.failures) FROM inventory.products WHERE sku='flash'`).Scan(&stock, &confirmed, &failed)
			if err != nil || failed != 0 {
				t.Fatal(s.Tenant, err, failed)
			}
			if confirmed == 1 {
				if stock != 99-i {
					t.Fatalf("%s stock %d", s.Tenant, stock)
				}
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
