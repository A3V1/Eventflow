package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Each topic has one logical recipient. The inbox insert, business writes,
// and next event commit together. Redeliveries use the same history ID.
func (s *Service) apply(ctx context.Context, topic string, body []byte) error {
	var e Event
	if err := json.Unmarshal(body, &e); err != nil {
		return err
	}
	if e.Version != 1 || !validID(e.ID) || routes[e.Kind] != topic || topic == deadTopic {
		return errors.New("unrecognized event contract")
	}
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var trusted bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM events.history
   WHERE id=$1 AND topic=$2 AND envelope=$3::jsonb)`, e.ID, topic, body).Scan(&trusted)
		if err != nil {
			return err
		}
		if !trusted {
			return errors.New("event does not match persisted history")
		}
		tag, err := tx.Exec(ctx, "INSERT INTO events.processed(event_id) VALUES($1) ON CONFLICT DO NOTHING", e.ID)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		switch topic {
		case inventoryTopic:
			err = inventory(ctx, tx, e)
		case paymentTopic:
			err = payment(ctx, tx, e)
		case orderTopic:
			err = transition(ctx, tx, e)
		case notifyTopic:
			_, err = tx.Exec(ctx, "INSERT INTO messaging.notifications(order_id,kind) VALUES($1,$2) ON CONFLICT DO NOTHING", e.Entity, e.Kind)
		case rawTopic:
			// The processed receipt makes a validated raw event queryable as complete.
		default:
			return fmt.Errorf("unexpected topic %q", topic)
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE events.failures SET resolved_at=now() WHERE event_id=$1 AND resolved_at IS NULL", e.ID)
		return err
	})
	if err == nil && e.Purchase != nil {
		s.invalidate(ctx, "order:"+e.Entity, "product:"+e.Purchase.SKU)
	}
	return err
}

func next(ctx context.Context, tx pgx.Tx, e Event, kind, reason string) error {
	return emit(ctx, tx, Event{Kind: kind, Entity: e.Entity, Purchase: e.Purchase, Reason: reason})
}

func inventory(ctx context.Context, tx pgx.Tx, e Event) error {
	if e.Kind == "order.created" {
		tag, err := tx.Exec(ctx, "UPDATE inventory.products SET stock=stock-$2 WHERE sku=$1 AND stock >= $2", e.Purchase.SKU, e.Purchase.Quantity)
		if err != nil {
			return err
		}
		state, reason := "reserved", ""
		if tag.RowsAffected() == 0 {
			state, reason = "rejected", "out_of_stock"
		}
		_, err = tx.Exec(ctx, `INSERT INTO inventory.reservations(order_id,sku,quantity,state)
   VALUES($1,$2,$3,$4)`, e.Entity, e.Purchase.SKU, e.Purchase.Quantity, state)
		if err != nil {
			return err
		}
		return next(ctx, tx, e, "inventory."+state, reason)
	}
	// Only a held reservation can restore stock. Use the original stored quantity.
	var sku string
	var qty int
	err := tx.QueryRow(ctx, `UPDATE inventory.reservations SET state='released'
  WHERE order_id=$1 AND state='reserved' RETURNING sku,quantity`, e.Entity).Scan(&sku, &qty)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "UPDATE inventory.products SET stock=stock+$2 WHERE sku=$1", sku, qty); err != nil {
		return err
	}
	return next(ctx, tx, e, "inventory.released", e.Reason)
}

func payment(ctx context.Context, tx pgx.Tx, e Event) error {
	if e.Kind == "refund.requested" {
		tag, err := tx.Exec(ctx, `UPDATE billing.payments SET state='refunded',updated_at=now()
   WHERE order_id=$1 AND state='authorized'`, e.Entity)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("no authorized payment to refund")
		}
		return next(ctx, tx, e, "payment.refunded", e.Reason)
	}
	state, reason := "authorized", ""
	switch e.Purchase.Simulation {
	case "decline":
		state, reason = "declined", "payment_declined"
	case "timeout":
		// A deterministic outage. Replaying this exact authorization after
		// quarantine simulates the provider coming back online.
		var recovered bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM events.replays r
   JOIN events.failures f ON f.event_id=r.event_id
   WHERE r.event_id=$1 AND r.requested_at>=f.failed_at)`, e.ID).Scan(&recovered)
		if err != nil {
			return err
		}
		if !recovered {
			return errors.New("simulated provider timeout")
		}
	}
	_, err := tx.Exec(ctx, "INSERT INTO billing.payments(order_id,state) VALUES($1,$2)", e.Entity, state)
	if err != nil {
		return err
	}
	return next(ctx, tx, e, "payment."+state, reason)
}

func transition(ctx context.Context, tx pgx.Tx, e Event) error {
	from, to := "pending", "cancelled"
	if e.Kind == "payment.authorized" {
		to = "confirmed"
	}
	if e.Reason == "customer_cancelled" {
		from = "refunding"
	}
	tag, err := tx.Exec(ctx, `UPDATE sales.checkouts SET status=$2,reason=$3 WHERE id=$1 AND status=$4`, e.Entity, to, e.Reason, from)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("invalid order transition")
	}
	return next(ctx, tx, e, "order."+to, e.Reason)
}
