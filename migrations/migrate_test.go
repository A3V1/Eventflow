package migrations

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestWaitForStartup(t *testing.T) {
	starting := fmt.Errorf("connecting: %w", &pgconn.PgError{Code: "57P03"})
	calls := 0
	err := waitForStartup(t.Context(), func(context.Context) error {
		calls++
		if calls == 1 {
			return starting
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatal(calls, err)
	}
	denied := &pgconn.PgError{Code: "28P01"}
	err = waitForStartup(t.Context(), func(context.Context) error { return denied })
	if !errors.Is(err, denied) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = waitForStartup(ctx, func(context.Context) error { return starting })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
