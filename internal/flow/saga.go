package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type delivery struct {
	body   []byte
	parent string
}

// Validate the persisted envelope even on a duplicate. Each statement runs
// in partition order, so repeated IDs in the same fetch are claimed once.
const claimEvent = `
WITH trusted AS (
 SELECT id FROM events.history WHERE id=$1 AND topic=$2 AND envelope=$3::jsonb
), claimed AS (
 INSERT INTO events.processed(event_id) SELECT id FROM trusted
 ON CONFLICT DO NOTHING RETURNING event_id
)
SELECT EXISTS(SELECT FROM trusted), EXISTS(SELECT FROM claimed)`

// Each phase pipelines SQL over one connection. No business writes, inbox
// receipts or outbox rows become visible until all three phases succeed.
func (s *Service) apply(ctx context.Context, topic string, batch []delivery) error {
	var claims, effects, outbox pgx.Batch
	var keys []string
	for _, d := range batch {
		var e Event
		if err := json.Unmarshal(d.body, &e); err != nil {
			return err
		}
		if e.Version != 1 || !validID(e.ID) || routes[e.Kind] != topic || topic == deadTopic {
			return errors.New("unrecognized event contract")
		}
		if e.Purchase != nil {
			keys = append(keys, "order:"+e.Entity, "product:"+e.Purchase.SKU)
		}
		claims.Queue(claimEvent, e.ID, topic, d.body).QueryRow(func(row pgx.Row) error {
			var trusted, fresh bool
			if err := row.Scan(&trusted, &fresh); err != nil {
				return err
			}
			if !trusted {
				return errors.New("event does not match persisted history")
			}
			if !fresh {
				return nil
			}
			effects.Queue("UPDATE events.failures SET resolved_at=now() WHERE event_id=$1 AND resolved_at IS NULL", e.ID)
			return schedule(&effects, &outbox, topic, e, d.parent)
		})
	}
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, phase := range []*pgx.Batch{&claims, &effects, &outbox} {
			if phase.Len() > 0 {
				if err := tx.SendBatch(ctx, phase).Close(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err == nil {
		s.changed.Store(true)
		if len(keys) > 0 {
			s.invalidate(ctx, keys...)
		}
	}
	return err
}

// Enqueue follow-ups in SQL result order, including when an earlier result
// determines whether the next message is a reservation or a rejection.
func schedule(b, out *pgx.Batch, topic string, e Event, parent string) error {
	next := func(kind, reason string) error {
		return enqueue(out, Event{Kind: kind, Entity: e.Entity, Purchase: e.Purchase, Reason: reason}, parent)
	}
	changed := func(kind, reason string) func(pgconn.CommandTag) error {
		return func(tag pgconn.CommandTag) error {
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("invalid transition for %s", e.Kind)
			}
			return next(kind, reason)
		}
	}
	switch topic {
	case inventoryTopic:
		if e.Kind == "order.created" {
			b.Queue(`WITH taken AS (
  UPDATE inventory.products SET stock=stock-$2 WHERE sku=$1 AND stock >= $2 RETURNING sku
)
INSERT INTO inventory.reservations(order_id,sku,quantity,state)
VALUES ($3,$1,$2,CASE WHEN EXISTS(SELECT FROM taken) THEN 'reserved' ELSE 'rejected' END)
RETURNING state`, e.Purchase.SKU, e.Purchase.Quantity, e.Entity).QueryRow(func(row pgx.Row) error {
				var state string
				if err := row.Scan(&state); err != nil {
					return err
				}
				if state == "rejected" {
					return next("inventory.rejected", "out_of_stock")
				}
				return next("inventory.reserved", "")
			})
		} else {
			// Only a held reservation can restore its original quantity.
			b.Queue(`WITH released AS (
  UPDATE inventory.reservations SET state='released'
  WHERE order_id=$1 AND state='reserved' RETURNING sku,quantity
)
UPDATE inventory.products p SET stock=p.stock+r.quantity FROM released r WHERE p.sku=r.sku`, e.Entity).
				Exec(changed("inventory.released", e.Reason))
		}
	case paymentTopic:
		if e.Kind == "refund.requested" {
			b.Queue(`UPDATE billing.payments SET state='refunded',updated_at=now()
  WHERE order_id=$1 AND state='authorized'`, e.Entity).Exec(changed("payment.refunded", e.Reason))
			break
		}
		state, reason := "authorized", ""
		switch e.Purchase.Simulation {
		case "decline":
			state, reason = "declined", "payment_declined"
		case "timeout":
			// A timeout can succeed only after quarantine and an explicit replay.
			b.Queue(`SELECT EXISTS(SELECT 1 FROM events.replays r
   JOIN events.failures f ON f.event_id=r.event_id
   WHERE r.event_id=$1 AND r.requested_at>=f.failed_at)`, e.ID).QueryRow(func(row pgx.Row) error {
				var recovered bool
				if err := row.Scan(&recovered); err != nil {
					return err
				}
				if !recovered {
					return errors.New("simulated provider timeout")
				}
				return nil
			})
		}
		b.Queue("INSERT INTO billing.payments(order_id,state) VALUES($1,$2)", e.Entity, state).
			Exec(changed("payment."+state, reason))
	case orderTopic:
		from, to := "pending", "cancelled"
		if e.Kind == "payment.authorized" {
			to = "confirmed"
		}
		if e.Reason == "customer_cancelled" {
			from = "refunding"
		}
		b.Queue("UPDATE sales.checkouts SET status=$2,reason=$3 WHERE id=$1 AND status=$4", e.Entity, to, e.Reason, from).
			Exec(changed("order."+to, e.Reason))
	case notifyTopic:
		b.Queue("INSERT INTO messaging.notifications(order_id,kind) VALUES($1,$2) ON CONFLICT DO NOTHING", e.Entity, e.Kind)
	case rawTopic:
		// The inbox receipt completes raw event ingestion.
	default:
		return fmt.Errorf("unexpected topic %q", topic)
	}
	return nil
}
