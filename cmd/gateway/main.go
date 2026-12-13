package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var token = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)
var uuid = regexp.MustCompile(`^[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}$`)

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}
func result(w http.ResponseWriter, status int, v any, err error) {
	switch {
	case err == nil:
		reply(w, status, v)
	case errors.Is(err, pgx.ErrNoRows):
		fail(w, 404, "not found")
	case errors.Is(err, errStock), errors.Is(err, errConflict):
		fail(w, 409, err.Error())
	default:
		slog.Error("database operation failed", "error", err)
		fail(w, 503, "database unavailable")
	}
}
func handler(s store, key string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		var p Purchase
		k := r.Header.Get("Idempotency-Key")
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		d.DisallowUnknownFields()
		if !token.MatchString(k) || d.Decode(&p) != nil || d.Decode(new(any)) != io.EOF || !token.MatchString(p.SKU) || p.Quantity < 1 || p.Quantity > 10000 {
			fail(w, 400, "invalid idempotency key or purchase")
			return
		}
		o, fresh, err := s.buy(r.Context(), k, p)
		status := 200
		if fresh {
			status = 201
		}
		result(w, status, o, err)
	})
	api.HandleFunc("GET /products/{sku}", func(w http.ResponseWriter, r *http.Request) {
		sku := r.PathValue("sku")
		var stock int
		err := s.QueryRow(r.Context(), "SELECT stock FROM inventory.products WHERE sku=$1", sku).Scan(&stock)
		result(w, 200, map[string]any{"sku": sku, "stock": stock}, err)
	})
	order := func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !uuid.MatchString(id) {
			fail(w, 400, "invalid order id")
			return
		}
		var o Order
		var err error
		if r.Method == "POST" {
			o, err = s.cancel(r.Context(), id)
		} else {
			o, err = readOrder(s.QueryRow(r.Context(), "SELECT "+columns+" FROM sales.orders WHERE id=$1", id))
		}
		result(w, 200, o, err)
	}
	api.HandleFunc("GET /orders/{id}", order)
	api.HandleFunc("POST /orders/{id}/cancel", order)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if r.URL.Path == "/healthz" {
			reply(w, 200, "ok")
			return
		}
		if r.URL.Path == "/readyz" {
			result(w, 200, "ready", s.Ping(ctx))
			return
		}
		if key == "" || subtle.ConstantTimeCompare([]byte(key), []byte(r.Header.Get("X-API-Key"))) != 1 {
			fail(w, 401, "unauthorized")
			return
		}
		api.ServeHTTP(w, r.WithContext(ctx))
	})
}
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	key, url := os.Getenv("API_KEY"), os.Getenv("DATABASE_URL")
	if key == "" || url == "" {
		return errors.New("set API_KEY and DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	srv := http.Server{Addr: addr, Handler: handler(store{pool}, key), ReadTimeout: 6 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	slog.Info("gateway starting", "address", addr)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		timeout, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		return srv.Shutdown(timeout)
	}
}
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}
