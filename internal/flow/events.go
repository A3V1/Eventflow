package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/propagation"
)

type Service struct {
	Targets map[string]string
	Tenant  string
	DB      *pgxpool.Pool
	Redis   *redis.Client
	Brokers []string
	cache   redisCircuit
	changed atomic.Bool
}

type Purchase struct {
	SKU        string `json:"sku"`
	Quantity   int    `json:"quantity"`
	Simulation string `json:"payment"`
}

type Order struct {
	ID string `json:"id"`
	Purchase
	Status  string    `json:"status"`
	Reason  string    `json:"reason,omitempty"`
	Created time.Time `json:"created_at"`
}

type Input struct {
	ID     string          `json:"id"`
	Entity string          `json:"entity_id"`
	Name   string          `json:"type"`
	Data   json.RawMessage `json:"data"`
}

type Event struct {
	ID       string          `json:"id"`
	Version  int             `json:"version"`
	Kind     string          `json:"kind"`
	Entity   string          `json:"entity_id"`
	Purchase *Purchase       `json:"purchase,omitempty"`
	Reason   string          `json:"reason,omitempty"`
	Name     string          `json:"type,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
}

const (
	inventoryTopic = "inventory.commands"
	paymentTopic   = "payments.commands"
	orderTopic     = "orders.events"
	notifyTopic    = "notifications.events"
	rawTopic       = "events.raw"
	deadTopic      = "events.dlq"
)

var Consumers = map[string]string{
	"inventory": inventoryTopic, "payment": paymentTopic, "order": orderTopic, "notification": notifyTopic, "ingestion": rawTopic,
}
var routes = map[string]string{
	"order.created": inventoryTopic, "payment.declined": inventoryTopic, "payment.refunded": inventoryTopic,
	"inventory.reserved": paymentTopic, "refund.requested": paymentTopic,
	"inventory.rejected": orderTopic, "inventory.released": orderTopic, "payment.authorized": orderTopic,
	"order.confirmed": notifyTopic, "order.cancelled": notifyTopic,
	"raw": rawTopic, "delivery.failed": deadTopic,
}

var (
	errConflict = errors.New("idempotency key or event ID reused with different data")
	errPending  = errors.New("wait for the order to complete before cancelling")
	errInvalid  = errors.New("invalid input")
)
var propagationFormat = propagation.TraceContext{}

func traceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagationFormat.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

func queue(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, insertOutbox, id, traceParent(ctx))
	return err
}

func (e Event) destination() (topic, key string) {
	topic, key = routes[e.Kind], e.Entity
	if topic == inventoryTopic {
		key = e.Purchase.SKU
	}
	if topic == deadTopic {
		key = e.ID
	}
	return topic, key
}

const insertHistory = `INSERT INTO events.history(id,entity,topic,partition_key,envelope)
 VALUES($1,$2,$3,$4,$5)`
const insertOutbox = "INSERT INTO events.outbox(event_id,traceparent) VALUES($1,$2)"

// Internally generated events always have fresh IDs. A collision must roll
// back the business transaction rather than silently skipping its delivery.
func enqueue(b *pgx.Batch, e Event, parent string) error {
	e.Version, e.ID = 1, uuid.NewString()
	topic, key := e.destination()
	if topic == "" {
		return fmt.Errorf("missing route for %s", e.Kind)
	}
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	b.Queue(insertHistory, e.ID, e.Entity, topic, key, body)
	b.Queue(insertOutbox, e.ID, parent)
	return nil
}

// Caller-supplied IDs require content comparison on redelivery.
func emit(ctx context.Context, tx pgx.Tx, e Event) error {
	if e.ID == "" {
		var b pgx.Batch
		if err := enqueue(&b, e, traceParent(ctx)); err != nil {
			return err
		}
		return tx.SendBatch(ctx, &b).Close()
	}
	e.Version = 1
	topic, key := e.destination()
	if topic == "" {
		return fmt.Errorf("missing route for %s", e.Kind)
	}
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, insertHistory+" ON CONFLICT(id) DO NOTHING", e.ID, e.Entity, topic, key, body)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var same bool
		if err = tx.QueryRow(ctx, "SELECT envelope=$2::jsonb FROM events.history WHERE id=$1", e.ID, body).Scan(&same); err != nil {
			return err
		}
		if !same {
			return errConflict
		}
		return nil
	}
	return queue(ctx, tx, e.ID)
}

func (s *Service) replay(ctx context.Context, id string) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO events.replays(event_id)
   SELECT id FROM events.history WHERE id=$1 AND topic<>$2`, id, deadTopic)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return pgx.ErrNoRows
		}
		return queue(ctx, tx, id)
	})
}

const columns = "id::text,sku,quantity,simulation,status,reason,created_at"

func scanOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.SKU, &o.Quantity, &o.Simulation, &o.Status, &o.Reason, &o.Created)
	return o, err
}
func (s *Service) checkout(ctx context.Context, key string, p Purchase) (o Order, fresh bool, err error) {
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var e error
		o, e = scanOrder(tx.QueryRow(ctx, `INSERT INTO sales.checkouts(request_key,sku,quantity,simulation)
    SELECT $1,sku,$3,$4 FROM inventory.products WHERE sku=$2
    ON CONFLICT(request_key) DO NOTHING RETURNING `+columns, key, p.SKU, p.Quantity, p.Simulation))
		if errors.Is(e, pgx.ErrNoRows) {
			o, e = scanOrder(tx.QueryRow(ctx, "SELECT "+columns+" FROM sales.checkouts WHERE request_key=$1", key))
			if e == nil && o.Purchase != p {
				return errConflict
			}
			return e
		}
		if e != nil {
			return e
		}
		fresh = true
		return emit(ctx, tx, Event{Kind: "order.created", Entity: o.ID, Purchase: &p})
	})
	return
}
func (s *Service) cancel(ctx context.Context, id string) (o Order, err error) {
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var e error
		o, e = scanOrder(tx.QueryRow(ctx, "SELECT "+columns+" FROM sales.checkouts WHERE id=$1 FOR UPDATE", id))
		if e != nil {
			return e
		}
		switch o.Status {
		case "pending":
			return errPending
		case "confirmed":
			o.Status = "refunding"
			if _, e = tx.Exec(ctx, "UPDATE sales.checkouts SET status='refunding' WHERE id=$1", id); e != nil {
				return e
			}
			return emit(ctx, tx, Event{Kind: "refund.requested", Entity: id, Purchase: &o.Purchase, Reason: "customer_cancelled"})
		}
		return nil
	})
	return
}
