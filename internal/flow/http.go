package flow

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var token = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)

func validID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && id == u.String() && u != uuid.Nil
}

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, msg string) {
	respond(w, status, map[string]string{"error": msg})
}
func result(w http.ResponseWriter, status int, v any, err error) {
	var pg *pgconn.PgError
	switch {
	case err == nil:
		respond(w, status, v)
	case errors.Is(err, pgx.ErrNoRows):
		fail(w, 404, "not found")
	case errors.Is(err, errConflict), errors.Is(err, errPending):
		fail(w, 409, err.Error())
	case errors.Is(err, errInvalid), errors.As(err, &pg) && strings.HasPrefix(pg.Code, "22"):
		fail(w, 400, "invalid input")
	default:
		slog.Error("request failed", "error", err)
		fail(w, 503, "service unavailable")
	}
}
func decode(w http.ResponseWriter, r *http.Request, v any, maxBytes int64) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	d.DisallowUnknownFields()
	return d.Decode(v) == nil && d.Decode(new(any)) == io.EOF
}

func (s *Service) create(w http.ResponseWriter, r *http.Request) {
	var p Purchase
	k := r.Header.Get("Idempotency-Key")
	if !token.MatchString(k) || !decode(w, r, &p, 4096) || !token.MatchString(p.SKU) || p.Quantity < 1 || p.Quantity > 10000 {
		fail(w, 400, "invalid order or Idempotency-Key")
		return
	}
	if p.Simulation == "" {
		p.Simulation = "approve"
	}
	switch p.Simulation {
	case "approve", "decline", "timeout":
	default:
		fail(w, 400, "payment must be approve, decline or timeout")
		return
	}
	o, fresh, err := s.checkout(r.Context(), k, p)
	status := 200
	if fresh {
		status = 202
	}
	if err == nil {
		w.Header().Set("Location", "/orders/"+o.ID)
	}
	result(w, status, o, err)
}

func (s *Service) ingest(w http.ResponseWriter, r *http.Request) {
	var inputs []Input
	if !decode(w, r, &inputs, 512<<10) || len(inputs) < 1 || len(inputs) > 100 {
		fail(w, 400, "expected an array of 1 to 100 events")
		return
	}
	for _, e := range inputs {
		if !validID(e.ID) || !token.MatchString(e.Entity) || !token.MatchString(e.Name) || len(e.Data) == 0 || e.Data[0] != '{' || len(e.Data) > 32768 {
			fail(w, 400, "invalid event id, entity_id, type or data object")
			return
		}
	}
	ctx := r.Context()
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		for _, e := range inputs {
			if err := emit(ctx, tx, Event{ID: e.ID, Kind: "raw", Entity: e.Entity, Name: e.Name, Data: e.Data}); err != nil {
				return err
			}
		}
		return nil
	})
	result(w, 202, map[string]int{"accepted": len(inputs)}, err)
}

const orderDetails = `SELECT jsonb_build_object('id',c.id,'sku',c.sku,'quantity',c.quantity,
 'status',c.status,'reason',c.reason,'created_at',c.created_at,'payment',c.simulation,
 'reservation',r.state,'payment_status',p.state,'notifications',
 (SELECT count(*) FROM messaging.notifications n WHERE n.order_id=c.id))
 FROM sales.checkouts c LEFT JOIN inventory.reservations r ON r.order_id=c.id
 LEFT JOIN billing.payments p ON p.order_id=c.id WHERE c.id=`
const orderView = orderDetails + "$1"
const productView = `SELECT jsonb_build_object('sku',sku,'stock',stock) FROM inventory.products WHERE sku=$1`
const orderHistory = `SELECT coalesce(jsonb_agg(jsonb_build_object('id',h.id,'kind',h.envelope->>'kind','topic',h.topic,
 'created_at',h.created_at,'processed_at',p.processed_at) ORDER BY h.seq),'[]')
 FROM events.history h LEFT JOIN events.processed p ON p.event_id=h.id
 WHERE h.topic NOT IN ('events.raw','events.dlq') AND h.entity=`
const timeline = orderHistory + "$1"
const eventView = `SELECT jsonb_build_object('event',h.envelope,'topic',h.topic,'created_at',h.created_at,
 'processed_at',p.processed_at,'replays',(SELECT count(*) FROM events.replays WHERE event_id=h.id))
 FROM events.history h LEFT JOIN events.processed p ON p.event_id=h.id WHERE h.id=$1 AND h.topic<>'events.dlq'`
const failuresView = `SELECT coalesce(jsonb_agg(to_jsonb(f) ORDER BY f.failed_at DESC),'[]')
 FROM (SELECT x.id,x.event_id,x.topic,x.source,x.message,x.attempts,x.failed_at,
 CASE WHEN h.topic <> 'events.raw' THEN h.entity END AS order_id
 FROM events.failures x LEFT JOIN events.history h ON h.id=x.event_id
 WHERE x.resolved_at IS NULL ORDER BY x.failed_at DESC LIMIT 100) f`

func (s *Service) query(sql string, hasID bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var args []any
		if hasID {
			args = append(args, r.PathValue("id"))
		}
		var data json.RawMessage
		err := s.DB.QueryRow(r.Context(), sql, args...).Scan(&data)
		result(w, 200, data, err)
	}
}
func (s *Service) view(prefix, field, sql string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue(field)
		if !token.MatchString(id) {
			fail(w, 400, "invalid identifier")
			return
		}
		data, err := s.cached(r.Context(), prefix+id, r.Header.Get("Cache-Control") == "no-cache", sql, id)
		result(w, 200, data, err)
	}
}
func (s *Service) api() *http.ServeMux {
	m := http.NewServeMux()
	s.developerAPI(m)
	m.HandleFunc("GET /dashboard", s.query(dashboardView, false))
	m.HandleFunc("GET /orders", s.listOrders)
	m.HandleFunc("POST /orders", s.create)
	m.HandleFunc("GET /orders/{id}", s.view("order:", "id", orderView))
	m.HandleFunc("GET /orders/{id}/events", s.query(timeline, true))
	m.HandleFunc("GET /products/{sku}", s.view("product:", "sku", productView))
	m.HandleFunc("POST /orders/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		o, err := s.cancel(r.Context(), id)
		if err == nil {
			s.invalidate(r.Context(), "order:"+id)
		}
		result(w, 202, o, err)
	})
	m.HandleFunc("POST /events", s.ingest)
	m.HandleFunc("GET /events/{id}", s.query(eventView, true))
	m.HandleFunc("GET /admin/failures", s.query(failuresView, false))
	m.HandleFunc("POST /admin/events/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		result(w, 202, map[string]string{"replayed": id}, s.replay(r.Context(), id))
	})
	return m
}

type recorded struct {
	http.ResponseWriter
	status int
}

func (w *recorded) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

// Handler uses the service lifetime for upgraded connections, which are outside
// net/http's request deadlines and shutdown tracking.
func (s *Service) Handler(lifetime context.Context, apiKey, adminKey string, rate int) http.Handler {
	return Handler(lifetime, []Account{{Service: s, Key: apiKey, Admin: adminKey, Rate: rate}})
}

func Handler(lifetime context.Context, accounts []Account) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		for _, account := range accounts {
			var ok bool
			err := account.Service.DB.QueryRow(ctx, "SELECT to_regclass('events.outbox') IS NOT NULL").Scan(&ok)
			if err != nil || !ok {
				fail(w, 503, "database not ready")
				return
			}
		}
		respond(w, 200, "ready")
	})
	if accounts[0].Key == "" {
		return mux
	}
	serveConsole(mux)
	serveDeveloper(mux)
	var gs gateways
	for _, a := range accounts {
		gs = append(gs, &gateway{Account: a, api: a.Service.api(), limit: limiter{rate: a.Rate}, feed: orderFeed{join: make(chan chan []byte), leave: make(chan chan []byte)}})
	}
	mux.HandleFunc("GET /ws/orders", gs.liveOrders(lifetime))
	slots := make(chan struct{}, 128)
	mux.HandleFunc("/", func(out http.ResponseWriter, r *http.Request) {
		started := time.Now()
		w := &recorded{out, 200}
		_, route := gs[0].api.Handler(r)
		w.Header().Set("Cache-Control", "private, no-store")
		parent := propagationFormat.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, cancel := context.WithTimeout(parent, 5*time.Second)
		defer cancel()
		ctx, span := otel.Tracer("eventflow").Start(ctx, "HTTP "+route, trace.WithSpanKind(trace.SpanKindServer))
		id := span.SpanContext().TraceID().String()
		w.Header().Set("X-Trace-ID", id)
		defer func() {
			span.SetAttributes(attribute.Int("http.response.status_code", w.status))
			span.End()
			requests.WithLabelValues(route, strconv.Itoa(w.status)).Observe(time.Since(started).Seconds())
			slog.Info("request", "route", route, "status", w.status, "trace", id, "duration_ms", time.Since(started).Milliseconds())
		}()
		g := gs.authenticate([]byte(r.Header.Get("X-API-Key")))
		if g == nil && route == "POST /events" {
			g = gs.publisher(ctx, r.Header.Get("X-API-Key"))
		}
		if g == nil {
			fail(w, 401, "unauthorized")
			return
		}
		if strings.Contains(route, " /admin/") && (g.Admin == "" || subtle.ConstantTimeCompare([]byte(g.Admin), []byte(r.Header.Get("X-Admin-Key"))) != 1) {
			fail(w, 403, "admin key required")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(w, 503, "gateway busy")
			return
		}
		if status, msg := g.admit(ctx); status != 0 {
			if msg == "rate limit exceeded" {
				w.Header().Set("Retry-After", "1")
			}
			fail(w, status, msg)
			return
		}
		g.api.ServeHTTP(w, r.WithContext(ctx))
		// All accepted mutations have committed by the time their handler returns.
		if r.Method == http.MethodPost && w.status == http.StatusAccepted {
			g.Service.changed.Store(true)
		}
	})
	return mux
}
