// Package testdb provides isolated PostgreSQL databases for integration tests.
package testdb

import (
	"context"
	"os"
	"strings"
	"testing"

	"eventflow/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// New applies the real migrations and drops the isolated database after the test.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL with CREATEDB privileges")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	root, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	name := "flowtest_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = root.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := root.Exec(ctx, "DROP DATABASE "+name); err != nil {
			t.Error(err)
		}
	})
	dbcfg := cfg.Copy()
	dbcfg.ConnConfig.Database = name
	db, err := pgxpool.NewWithConfig(ctx, dbcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err = migrations.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	return db
}
