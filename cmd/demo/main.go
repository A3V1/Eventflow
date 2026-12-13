// Command demo runs against the portable Windows PostgreSQL distribution
// beside this executable. Its database stays in demo-data.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"eventflow/internal/flow"
	"eventflow/internal/testinfra"
	"eventflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	duration := flag.Duration("duration", 0, "automatically stop after this duration")
	port := flag.Int("port", 8080, "loopback HTTP port")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if *duration > 0 {
		time.AfterFunc(*duration, cancel)
	}
	if err := run(ctx, *port); err != nil {
		slog.Error("demo stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, port int) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if err = os.Chdir(filepath.Dir(exe)); err != nil {
		return err
	}
	if err = os.MkdirAll("demo-data", 0700); err != nil {
		return err
	}
	const password = "demo-data/password"
	const data = "demo-data/postgres"
	pg := func(name string, args ...string) *exec.Cmd {
		cmd := exec.Command(filepath.Join("pg", "bin", name+".exe"), args...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		return cmd
	}
	if _, err = os.Stat(password); errors.Is(err, os.ErrNotExist) {
		if err = os.WriteFile(password, []byte(rand.Text()+"\n"), 0600); err != nil {
			return err
		}
	}
	secret, err := os.ReadFile(password)
	if err != nil {
		return err
	}
	if _, err = os.Stat(data + "/PG_VERSION"); errors.Is(err, os.ErrNotExist) {
		if err = pg("initdb", "-D", data, "-U", "postgres", "-A", "scram-sha-256", "--pwfile="+password, "-E", "UTF8", "--locale=C").Run(); err != nil {
			return err
		}
	}
	logFile, err := os.OpenFile("demo-data/postgres.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	db := pg("postgres", "-D", data, "-h", "127.0.0.1", "-p", "55439")
	db.Stderr = logFile
	if err = db.Start(); err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- db.Wait(); close(exited) }()
	defer func() {
		select {
		case <-exited:
			return
		default:
		}
		pid, err := os.ReadFile(data + "/postmaster.pid")
		if err == nil && strings.TrimSpace(strings.SplitN(string(pid), "\n", 2)[0]) == fmt.Sprint(db.Process.Pid) {
			pg("pg_ctl", "-D", data, "-m", "fast", "-t", "10", "stop").Run()
		}
	}()
	url := "postgres://postgres:" + strings.TrimSpace(string(secret)) + "@127.0.0.1:55439/postgres?sslmode=disable"
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	for i := 0; i < 100; i++ {
		select {
		case <-ctx.Done():
			return nil
		case <-exited:
			return errors.New("PostgreSQL exited, see demo-data/postgres.log")
		case <-time.After(100 * time.Millisecond):
		}
		if err = pool.Ping(ctx); err == nil {
			break
		}
	}
	if err != nil {
		return err
	}
	if err = migrations.Apply(ctx, pool); err != nil {
		return err
	}
	// The demo broker is ephemeral. Rebuild only unhandled deliveries from
	// durable history. Quarantined events still require explicit replay.
	_, err = pool.Exec(ctx, `INSERT INTO events.outbox(event_id,traceparent)
	  SELECT h.id,'' FROM events.history h
	  WHERE topic <> 'events.dlq'
	  AND NOT EXISTS (SELECT FROM events.processed WHERE event_id=h.id)
	  AND NOT EXISTS (SELECT FROM events.outbox WHERE event_id=h.id)
	  AND NOT EXISTS (SELECT FROM events.failures f WHERE f.event_id=h.id AND f.resolved_at IS NULL
	    AND NOT EXISTS (SELECT FROM events.replays r WHERE r.event_id=h.id AND r.requested_at>=f.failed_at))
	  ORDER BY h.seq`)
	if err != nil {
		return err
	}
	broker, err := testinfra.Kafka()
	if err != nil {
		return err
	}
	defer broker.Close()
	redis, stop, err := testinfra.Redis()
	if err != nil {
		return err
	}
	defer stop()
	cache := flow.NewCache(redis.Addr())
	defer cache.Close()
	s := flow.Service{DB: pool, Redis: cache, Brokers: broker.ListenAddrs()}
	shutdown, err := flow.Tracing(ctx, "demo", "")
	if err != nil {
		return err
	}
	defer shutdown(context.Background())
	fmt.Println("EventFlow local demo | PostgreSQL + kfake + miniredis | Ctrl+C to stop")
	return s.Run(ctx, "all", fmt.Sprintf("127.0.0.1:%d", port), "local-demo", "local-admin", 200)
}
