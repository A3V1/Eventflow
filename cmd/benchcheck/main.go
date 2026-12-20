// benchcheck provisions one disposable sale or audits it after k6 finishes.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Keyed records use Kafka's Murmur2 hash. Order the keys so the round-robin
// load generator cycles through partitions on every four requests.
func saleKeys(prefix, layout string, buyers int) ([]string, error) {
	if !regexp.MustCompile(`^bench-[0-9a-f]{32}$`).MatchString(prefix) || buyers < 2 {
		return nil, fmt.Errorf("invalid benchmark prefix or buyer count")
	}
	if layout == "single" {
		return []string{prefix}, nil
	}
	if (layout != "shared" && layout != "spread") || buyers%16 != 0 {
		return nil, fmt.Errorf("eight-product sales require shared or spread layout and a multiple of 16 buyers")
	}
	partitioner := kgo.StickyKeyPartitioner(nil).ForTopic("inventory.commands")
	partition := func(s string) int {
		return partitioner.Partition(&kgo.Record{Key: []byte(s)}, 4)
	}
	first := partition(prefix)
	keys := make([]string, 0, 8)
	for i := 0; len(keys) < 8 && i < 1024; i++ {
		key := fmt.Sprintf("%s-%04d", prefix, i)
		want := first
		if layout == "spread" {
			want = (first + len(keys)) % 4
		}
		if partition(key) == want {
			keys = append(keys, key)
		}
	}
	if len(keys) != 8 {
		return nil, fmt.Errorf("could not select eight keys for %s", layout)
	}
	return keys, nil
}

//go:embed audit.sql
var audit string

// A delivery still in the outbox has no consumer receipt either. Count it
// once, on the publisher side, so we can tell which stage actually stalled.
const snapshot = `
WITH sale AS (
    SELECT id, status FROM sales.checkouts WHERE sku=ANY($1)
), deliveries AS (
    SELECT h.id,h.topic FROM sale c JOIN events.history h ON h.entity=c.id::text
    UNION ALL
    SELECT id,topic FROM events.history WHERE entity=ANY($1) AND topic='events.raw'
), pending AS (
    SELECT h.topic, o.event_id IS NOT NULL AS queued, p.event_id IS NOT NULL AS processed
    FROM deliveries h
    LEFT JOIN events.outbox o ON o.event_id=h.id
    LEFT JOIN events.processed p ON p.event_id=h.id
    WHERE p.event_id IS NULL OR o.event_id IS NOT NULL OR h.topic='events.raw'
)
SELECT json_build_object(
    'total', (SELECT count(*) FROM sale),
    'confirmed', (SELECT count(*) FROM sale WHERE status='confirmed'),
    'queued', count(*) FILTER (WHERE queued),
    'ingestion', count(*) FILTER (WHERE NOT queued AND NOT processed AND topic='events.raw'),
    'ingested', count(*) FILTER (WHERE processed AND topic='events.raw'),
    'inventory', count(*) FILTER (WHERE NOT queued AND topic='inventory.commands'),
    'payment', count(*) FILTER (WHERE NOT queued AND topic='payments.commands'),
    'order', count(*) FILTER (WHERE NOT queued AND topic='orders.events'),
    'notification', count(*) FILTER (WHERE NOT queued AND topic='notifications.events')
) FROM pending`

type result struct {
	Orders, Confirmed, SoldOut, Payments, Stock int
	Invalid, Unprocessed, Failures, Queued      int
	TerminalPerSecond                           float64
	TerminalMs, ConfirmationMs                  []float64
	TopicMs                                     map[string][]float64
}

func (r result) valid(buyers int) bool {
	return r.Orders == buyers && r.Confirmed == buyers/2 && r.SoldOut == buyers-buyers/2 &&
		r.Payments == r.Confirmed && r.Stock == 0 && r.Invalid == 0 &&
		r.Failures == 0 && r.Unprocessed == 0 && r.Queued == 0 &&
		len(r.TerminalMs) == 3 && len(r.ConfirmationMs) == 3 && r.TerminalPerSecond > 0
}

func main() {
	prepare := flag.Bool("prepare", false, "insert a new sale with one unit per two buyers")
	observe := flag.Bool("snapshot", false, "print pending work by stage for the current sale")
	sku := flag.String("sku", "", "unique benchmark product")
	layout := flag.String("layout", "single", "inventory distribution: single, shared or spread")
	buyers := flag.Int("buyers", 0, "expected number of orders")
	flag.Parse()
	url := os.Getenv("BENCH_DATABASE_URL")
	if url == "" {
		log.Fatal("set BENCH_DATABASE_URL")
	}
	keys, err := saleKeys(*sku, *layout, *buyers)
	if err != nil {
		log.Fatal(err)
	}
	timeout := 10 * time.Minute
	if *observe {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if *observe {
		var body []byte
		err = db.QueryRow(ctx, snapshot, keys).Scan(&body)
		if err == nil {
			fmt.Println(string(body))
		}
	} else if *prepare {
		_, err = db.Exec(ctx, "INSERT INTO inventory.products(sku,stock) SELECT unnest($1::text[]),$2", keys, *buyers/len(keys)/2)
		if err == nil {
			fmt.Println(strings.Join(keys, ","))
		}
	} else {
		err = verify(ctx, db, keys, *buyers)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func verify(ctx context.Context, db *pgxpool.Pool, keys []string, buyers int) error {
	// Only the benchmark uses this stack. Wait for the asynchronous notification
	// consumer too, without adding GET traffic to the measured gateway.
	for tick := 0; ; tick++ {
		var orders, pending, queued, failures int
		err := db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE n.order_id IS NULL),
			(SELECT count(*) FROM events.outbox), (SELECT count(*) FROM events.failures)
			FROM sales.checkouts c LEFT JOIN messaging.notifications n
			ON c.id=n.order_id AND n.kind='order.'||c.status WHERE c.sku=ANY($1)`, keys).
			Scan(&orders, &pending, &queued, &failures)
		if err != nil {
			return err
		}
		if orders != buyers || failures != 0 || pending == 0 && queued == 0 {
			break
		}
		if tick%10 == 0 {
			log.Printf("%d/%d notified, %d queued", orders-pending, buyers, queued)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%d still waiting, %d queued: %w", pending, queued, ctx.Err())
		case <-time.After(time.Second):
		}
	}
	var r result
	err := db.QueryRow(ctx, audit, keys, buyers/len(keys)).Scan(&r.Orders, &r.Confirmed, &r.SoldOut, &r.Payments,
		&r.Stock, &r.Invalid, &r.Unprocessed, &r.Failures, &r.Queued, &r.TerminalPerSecond,
		&r.TerminalMs, &r.ConfirmationMs)
	if err != nil {
		return err
	}
	// A history row is written when the previous stage runs, and the inbox
	// receipt uses the next transaction's start time. This includes queueing.
	rows, err := db.Query(ctx, `SELECT h.topic,
		percentile_cont(ARRAY[.5,.95,.99]) WITHIN GROUP
			(ORDER BY extract(epoch FROM p.processed_at-h.created_at)*1000)
		FROM events.history h JOIN events.processed p ON h.id=p.event_id
		JOIN sales.checkouts c ON h.entity=c.id::text
		WHERE c.sku=ANY($1) GROUP BY h.topic`, keys)
	if err != nil {
		return err
	}
	defer rows.Close()
	r.TopicMs = make(map[string][]float64)
	for rows.Next() {
		var topic string
		var ms []float64
		if err := rows.Scan(&topic, &ms); err != nil {
			return err
		}
		r.TopicMs[topic] = ms
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		return err
	}
	if !r.valid(buyers) {
		return fmt.Errorf("sale failed reconciliation: %+v", r)
	}
	return nil
}
