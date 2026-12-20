package main

import (
	"maps"
	"slices"
	"testing"

	"eventflow/internal/testinfra/testdb"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSnapshotSeparatesDeliveryStages(t *testing.T) {
	db := testdb.New(t)
	ctx := t.Context()
	// Give each stage a different delivery state. Include another sale to
	// catch leakage from previous trials.
	_, err := db.Exec(ctx, `
		INSERT INTO inventory.products VALUES ('other',1);
		INSERT INTO sales.checkouts(request_key,sku,quantity,simulation,status)
		    VALUES ('a','flash',1,'approve','confirmed'), ('b','other',1,'approve','pending');
		INSERT INTO events.history(id,entity,topic,partition_key,envelope)
		    SELECT gen_random_uuid(),id::text,topic,sku,'{}'
		    FROM sales.checkouts CROSS JOIN unnest(ARRAY['inventory.commands','payments.commands',
		        'orders.events','notifications.events']) AS topic;
		INSERT INTO events.history(id,entity,topic,partition_key,envelope)
		    SELECT gen_random_uuid(),sku,'events.raw',sku,'{}' FROM inventory.products;
		INSERT INTO events.outbox(event_id,traceparent) SELECT id,'' FROM events.history WHERE topic='inventory.commands';
		INSERT INTO events.processed(event_id) SELECT id FROM events.history WHERE topic='orders.events';`)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want map[string]int) {
		t.Helper()
		var got map[string]int
		if err := db.QueryRow(ctx, snapshot, []string{"flash"}).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
	}
	check(map[string]int{"total": 1, "confirmed": 1, "queued": 1, "inventory": 0, "payment": 1,
		"order": 0, "notification": 1, "ingestion": 1, "ingested": 0})
	_, err = db.Exec(ctx, `
		DELETE FROM events.outbox;
		INSERT INTO events.processed(event_id) SELECT id FROM events.history ON CONFLICT DO NOTHING;`)
	if err != nil {
		t.Fatal(err)
	}
	check(map[string]int{"total": 1, "confirmed": 1, "queued": 0, "inventory": 0, "payment": 0,
		"order": 0, "notification": 0, "ingestion": 0, "ingested": 1})
}

func TestSaleLayouts(t *testing.T) {
	const prefix = "bench-1234567890abcdef1234567890abcdef"
	// Exercise the keyed path of the publisher's default partitioner.
	p := kgo.UniformBytesPartitioner(64<<10, true, true, nil).ForTopic("inventory.commands").(kgo.TopicBackupPartitioner)
	for _, tc := range []struct {
		layout           string
		skus, partitions int
	}{{"single", 1, 1}, {"shared", 8, 1}, {"spread", 8, 4}} {
		t.Run(tc.layout, func(t *testing.T) {
			keys, err := saleKeys(prefix, tc.layout, 10000)
			if err != nil || len(keys) != tc.skus {
				t.Fatal(keys, err)
			}
			again, err := saleKeys(prefix, tc.layout, 10000)
			if err != nil || !slices.Equal(keys, again) {
				t.Fatal("preparation and audit keys differ")
			}
			counts := map[int]int{}
			for i, key := range keys {
				if slices.Contains(keys[:i], key) {
					t.Fatal("duplicate key", key)
				}
				partition := p.PartitionByBackup(&kgo.Record{Key: []byte(key)}, 4, nil)
				counts[partition]++
			}
			if len(counts) != tc.partitions {
				t.Fatal(counts)
			}
			for _, n := range counts {
				if n != tc.skus/tc.partitions {
					t.Fatal("uneven partition load", counts)
				}
			}
		})
	}
	if _, err := saleKeys(prefix, "spread", 10008); err == nil {
		t.Fatal("accepted odd buyers per SKU")
	}
	if _, err := saleKeys(prefix, "unknown", 10000); err == nil {
		t.Fatal("accepted unknown layout")
	}
	if _, err := saleKeys("flash", "single", 10000); err == nil {
		t.Fatal("accepted non-benchmark SKU")
	}
}

func TestReconciliation(t *testing.T) {
	good := result{
		Orders: 100, Confirmed: 50, SoldOut: 50, Payments: 50,
		TerminalPerSecond: 40, TerminalMs: []float64{12, 20, 25}, ConfirmationMs: []float64{10, 15, 17},
	}
	if !good.valid(100) {
		t.Fatal("rejected a balanced sale")
	}
	for name, change := range map[string]func(*result){
		"missing order":       func(r *result) { r.Orders-- },
		"oversold":            func(r *result) { r.Confirmed++; r.SoldOut--; r.Payments++ },
		"wrong cancellation":  func(r *result) { r.SoldOut-- },
		"extra payment":       func(r *result) { r.Payments++ },
		"stock mismatch":      func(r *result) { r.Stock++ },
		"mismatched order":    func(r *result) { r.Invalid++ },
		"missing receipt":     func(r *result) { r.Unprocessed++ },
		"dead letter":         func(r *result) { r.Failures++ },
		"undelivered outbox":  func(r *result) { r.Queued++ },
		"missing percentiles": func(r *result) { r.ConfirmationMs = nil },
	} {
		t.Run(name, func(t *testing.T) {
			r := good
			change(&r)
			if r.valid(100) {
				t.Fatal("accepted a broken sale")
			}
		})
	}
}
