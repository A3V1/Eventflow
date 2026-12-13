package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"eventflow/internal/flow"
	"eventflow/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Hidden Windows workers do not receive the launcher's Ctrl+C. Let the
	// launcher ask them to leave their consumer groups before stopping Kafka.
	if path := os.Getenv("EVENTFLOW_STOP_FILE"); path != "" {
		go func() {
			tick := time.NewTicker(250 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					body, err := os.ReadFile(path)
					if err == nil && strings.TrimSpace(string(body)) == "stop" {
						stop()
						return
					}
				}
			}
		}()
	}
	if err := run(ctx); err != nil {
		slog.Error("eventflow stopped", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func run(ctx context.Context) error {
	role := "all"
	if len(os.Args) > 1 {
		role = os.Args[1]
	}
	brokers := strings.Split(env("KAFKA_BROKERS", "127.0.0.1:9092"), ",")
	if role == "topics" {
		return flow.Provision(ctx, brokers)
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("set DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	if role == "migrate" {
		return migrations.Apply(ctx, pool)
	}
	if role == "all" {
		if err = flow.Provision(ctx, brokers); err != nil {
			return err
		}
		if err = migrations.Apply(ctx, pool); err != nil {
			return err
		}
	}
	shutdown, err := flow.Tracing(ctx, role, os.Getenv("TRACE_URL"))
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		shutdown(c)
	}()
	cache := flow.NewCache(env("REDIS_ADDR", "127.0.0.1:6379"))
	defer cache.Close()
	s := flow.Service{DB: pool, Redis: cache, Brokers: brokers}
	rate, err := strconv.Atoi(env("RATE_LIMIT", "200"))
	if err != nil {
		return err
	}
	return s.Run(ctx, role, env("ADDR", "127.0.0.1:8080"), os.Getenv("API_KEY"), os.Getenv("ADMIN_KEY"), rate)
}
