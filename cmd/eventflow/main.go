package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"eventflow/internal/flow"
	"eventflow/migrations"
	"github.com/jackc/pgx/v5"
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
	accounts, err := configure(role)
	if err != nil {
		return err
	}
	cache := flow.NewCache(env("REDIS_ADDR", "127.0.0.1:6379"))
	defer cache.Close()
	var base *pgxpool.Pool
	if role != "topics" {
		url := os.Getenv("DATABASE_URL")
		if url == "" {
			return errors.New("set DATABASE_URL")
		}
		base, err = pgxpool.New(ctx, url)
		if err != nil {
			return err
		}
		defer base.Close()
	}
	for _, a := range accounts {
		s := a.Service
		s.Targets, err = flow.WebhookTargets(os.Getenv("WEBHOOK_TARGETS"), s.Tenant)
		if err != nil {
			return err
		}
		s.Redis = cache
		s.Brokers = brokers
		if role == "topics" || role == "all" {
			if err = s.Provision(ctx); err != nil {
				return err
			}
			if role == "topics" {
				continue
			}
		}
		s.DB = base
		migrate := role == "migrate" || role == "all"
		if s.Tenant != "" {
			cfg := base.Config()
			name := "eventflow_tenant_" + s.Tenant
			if migrate {
				var exists bool
				if err = base.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_database WHERE datname=$1)", name).Scan(&exists); err != nil {
					return err
				}
				if !exists {
					if _, err = base.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
						return err
					}
				}
			}
			cfg.ConnConfig.Database = name
			cfg.MaxConns = min(cfg.MaxConns, 3)
			s.DB, err = pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				return err
			}
			defer s.DB.Close()
		}
		if migrate {
			if err = migrations.Apply(ctx, s.DB); err != nil {
				return err
			}
		}
	}
	if role == "topics" || role == "migrate" {
		return nil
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
	return flow.RunAccounts(ctx, role, env("ADDR", "127.0.0.1:8080"), accounts)
}

type credentials struct {
	API   string `json:"api"`
	Admin string `json:"admin"`
	Rate  int    `json:"rate"`
	Daily int64  `json:"daily"`
}

func configure(role string) ([]flow.Account, error) {
	ids, keys := os.Getenv("TENANT_IDS"), os.Getenv("TENANT_KEYS")
	if ids == "" && keys == "" {
		rate, err := strconv.Atoi(env("RATE_LIMIT", "200"))
		return []flow.Account{{Service: &flow.Service{}, Key: os.Getenv("API_KEY"), Admin: os.Getenv("ADMIN_KEY"), Rate: rate}}, err
	}
	public := role == "gateway" || role == "all"
	names := strings.Split(ids, ",")
	var config map[string]credentials
	if public {
		d := json.NewDecoder(strings.NewReader(keys))
		d.DisallowUnknownFields()
		if d.Decode(&config) != nil || d.Decode(new(any)) != io.EOF || len(config) != len(names) {
			return nil, errors.New("TENANT_KEYS must contain credentials for each TENANT_IDS entry")
		}
	}
	valid := regexp.MustCompile("^[a-z][a-z0-9-]{0,30}$")
	seen := map[string]bool{}
	used := map[string]bool{}
	var accounts []flow.Account
	for _, name := range names {
		if !valid.MatchString(name) || seen[name] {
			return nil, errors.New("invalid or duplicate TENANT_IDS entry")
		}
		seen[name] = true
		c := config[name]
		if public {
			for _, key := range []string{c.API, c.Admin} {
				if key == "" || used[key] || strings.TrimSpace(key) != key || strings.ContainsAny(key, "\r\n") {
					return nil, errors.New("tenant keys must be distinct nonempty header values")
				}
				used[key] = true
			}
			if c.Rate < 1 || c.Daily < 1 {
				return nil, errors.New("each tenant needs positive rate and daily quotas")
			}
		}
		accounts = append(accounts, flow.Account{Service: &flow.Service{Tenant: name}, Key: c.API, Admin: c.Admin, Rate: c.Rate, Daily: c.Daily})
	}
	return accounts, nil
}
