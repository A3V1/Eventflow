package main

import (
	"context"

	"errors"

	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Purchase struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}
type Order struct {
	ID string `json:"id"`
	Purchase
	Status  string    `json:"status"`
	Created time.Time `json:"created_at"`
}

var errConflict = errors.New("idempotency key already used for another purchase")
var errStock = errors.New("insufficient stock")

const columns = "id::text,sku,quantity,status,created_at"

func readOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.SKU, &o.Quantity, &o.Status, &o.Created)
	return o, err
}

type store struct{ *pgxpool.Pool }

func (s store) buy(ctx context.Context, key string, p Purchase) (Order, bool, error) {
	tx, err := s.Begin(ctx)
	if err != nil {
		return Order{}, false, err
	}
	defer tx.Rollback(ctx)

	var sku string
	err = tx.QueryRow(ctx, "SELECT sku FROM inventory.products WHERE sku=$1", p.SKU).Scan(&sku)
	if err != nil {
		return Order{}, false, err
	}
	o, err := readOrder(tx.QueryRow(ctx, `INSERT INTO sales.orders(id,request_key,sku,quantity,status)
 VALUES(gen_random_uuid(),$1,$2,$3,'confirmed') ON CONFLICT(request_key) DO NOTHING RETURNING `+columns, key, p.SKU, p.Quantity))
	if errors.Is(err, pgx.ErrNoRows) {
		// A separate statement sees the competing insert after it commits.
		prior, e := readOrder(tx.QueryRow(ctx, "SELECT "+columns+" FROM sales.orders WHERE request_key=$1", key))
		if e == nil && prior.Purchase != p {
			e = errConflict
		}
		return prior, false, e
	}
	if err != nil {
		return Order{}, false, err
	}
	result, err := tx.Exec(ctx, `UPDATE inventory.products SET stock=stock-$2 WHERE sku=$1 AND stock >= $2`, p.SKU, p.Quantity)
	if err != nil {
		return Order{}, false, err
	}
	if result.RowsAffected() == 0 {
		return Order{}, false, errStock
	}
	return o, true, tx.Commit(ctx)
}

func (s store) cancel(ctx context.Context, id string) (Order, error) {
	tx, err := s.Begin(ctx)
	if err != nil {
		return Order{}, err
	}
	defer tx.Rollback(ctx)
	o, err := readOrder(tx.QueryRow(ctx, "SELECT "+columns+" FROM sales.orders WHERE id=$1 FOR UPDATE", id))
	if err != nil || o.Status == "cancelled" {
		return o, err
	}
	if _, err = tx.Exec(ctx, "UPDATE inventory.products SET stock=stock+$2 WHERE sku=$1", o.SKU, o.Quantity); err != nil {
		return Order{}, err
	}
	if _, err = tx.Exec(ctx, "UPDATE sales.orders SET status='cancelled' WHERE id=$1", id); err != nil {
		return Order{}, err
	}
	o.Status = "cancelled"
	return o, tx.Commit(ctx)
}
