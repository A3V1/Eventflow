package migrations

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var scripts embed.FS

// Apply runs idempotent SQL scripts in filename order before starting any roles.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	if err := waitForStartup(ctx, pool.Ping); err != nil {
		return fmt.Errorf("database readiness: %w", err)
	}
	entries, err := scripts.ReadDir(".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		body, err := scripts.ReadFile(entry.Name())
		if err != nil {
			return err
		}
		if _, err = pool.Exec(ctx, string(body)); err != nil {
			return fmt.Errorf("%s: %w", entry.Name(), err)
		}
	}
	return nil
}

// PostgreSQL may accept TCP connections while replaying its transaction log.
// Retry only cannot_connect_now, before executing any SQL scripts.
func waitForStartup(ctx context.Context, ping func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		err := ping(ctx)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "57P03" {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}
