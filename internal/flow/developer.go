package flow

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Endpoints come exclusively from deployment configuration. No caller-supplied
// paths, redirects or query parameters are added to them.
func WebhookTargets(raw string, tenant string) (map[string]string, error) {
	if raw == "" {
		return nil, nil
	}
	var projects map[string]map[string]string
	if json.Unmarshal([]byte(raw), &projects) != nil {
		return nil, errors.New("invalid WEBHOOK_TARGETS JSON")
	}
	if tenant == "" {
		tenant = "default"
	}
	targets := projects[tenant]
	for name, endpoint := range targets {
		u, err := url.Parse(endpoint)
		if !token.MatchString(name) || err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
			return nil, errors.New("invalid webhook target name or URL")
		}
	}
	return targets, nil
}

func secret() string {
	var b [32]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Publisher keys are valid only on POST /events. The namespace selects
// one database to check, and is itself covered by the stored digest.
func (gs gateways) publisher(ctx context.Context, key string) *gateway {
	parts := strings.Split(key, ".")
	if len(parts) != 3 || parts[0] != "efp" || len(parts[2]) != 64 {
		return nil
	}
	for _, g := range gs {
		if parts[1] != g.Service.Tenant {
			continue
		}
		digest := sha256.Sum256([]byte(key))
		var ok bool
		err := g.Service.DB.QueryRow(ctx, "SELECT EXISTS(SELECT FROM events.api_keys WHERE digest=$1 AND revoked_at IS NULL)", digest[:]).Scan(&ok)
		if err == nil && ok {
			return g
		}
		break
	}
	return nil
}

func (s *Service) developerAPI(m *http.ServeMux) {
	m.HandleFunc("GET /admin/targets", func(w http.ResponseWriter, r *http.Request) {
		names := []string{}
		for name := range s.Targets {
			names = append(names, name)
		}
		sort.Strings(names)
		respond(w, 200, names)
	})
	m.HandleFunc("POST /admin/keys", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Name string `json:"name"`
		}
		if !decode(w, r, &in, 1024) || !token.MatchString(in.Name) {
			fail(w, 400, "invalid key name")
			return
		}
		id, key := uuid.NewString(), "efp."+s.Tenant+"."+secret()
		digest := sha256.Sum256([]byte(key))
		_, err := s.DB.Exec(r.Context(), "INSERT INTO events.api_keys(id,name,digest) VALUES($1,$2,$3)", id, in.Name, digest[:])
		result(w, 201, map[string]string{"id": id, "key": key}, err)
	})
	m.HandleFunc("GET /admin/keys", s.query(`SELECT coalesce(jsonb_agg(to_jsonb(k) ORDER BY created_at DESC),'[]')
 FROM (SELECT id,name,created_at,revoked_at FROM events.api_keys) k`, false))
	m.HandleFunc("DELETE /admin/keys/{id}", s.updateResource("UPDATE events.api_keys SET revoked_at=now() WHERE id=$1 AND revoked_at IS NULL"))
	m.HandleFunc("POST /admin/subscriptions", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Source, Type, Target string }
		if !decode(w, r, &in, 2048) || s.Targets[in.Target] == "" || (in.Source != "system" && in.Source != "app") ||
			(in.Type != "*" && (!token.MatchString(in.Type) || in.Source == "system" && (routes[in.Type] == "" || in.Type == "raw" || in.Type == "delivery.failed"))) {
			fail(w, 400, "expected source app or system, event type or *, and a configured target")
			return
		}
		var id string
		signing := secret()
		err := s.DB.QueryRow(r.Context(), `INSERT INTO events.subscriptions(source,type,target,destination,secret)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING RETURNING id::text`, in.Source, in.Type, in.Target, s.Targets[in.Target], signing).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			fail(w, 409, "subscription already exists")
			return
		}
		result(w, 201, map[string]string{"id": id, "secret": signing}, err)
	})
	m.HandleFunc("GET /admin/subscriptions", s.query(`SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY created_at DESC),'[]')
 FROM (SELECT id,source,type,target,created_at,disabled_at FROM events.subscriptions) s`, false))
	m.HandleFunc("DELETE /admin/subscriptions/{id}", s.updateResource(`WITH disabled AS (
 UPDATE events.subscriptions SET disabled_at=now() WHERE id=$1 AND disabled_at IS NULL RETURNING id
 ), cancelled AS (UPDATE events.deliveries SET status='cancelled',updated_at=now()
 WHERE subscription_id IN (SELECT id FROM disabled) AND status IN ('pending','sending'))
 SELECT id FROM disabled`))
	m.HandleFunc("GET /admin/deliveries", s.listDeliveries)
	m.HandleFunc("GET /admin/webhooks/health", s.query(webhookHealth, false))
	m.HandleFunc("POST /admin/deliveries/{id}/replay", s.updateResource(`UPDATE events.deliveries d SET status='pending',attempts=0,replays=replays+1,due_at=now(),updated_at=now()
 WHERE d.id=$1 AND status='failed' AND EXISTS(SELECT FROM events.subscriptions WHERE id=d.subscription_id AND disabled_at IS NULL)`))
}

// Return the original JSON array shape. The last visible ID anchors the next
// page even if a replay changes its status or a newer delivery arrives.
func (s *Service) listDeliveries(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	status, target := q.Get("status"), q.Get("target")
	event, cursor := q.Get("event_id"), q.Get("cursor")
	limit := 100
	if q.Has("limit") {
		var err error
		limit, err = strconv.Atoi(q.Get("limit"))
		if err != nil || limit < 1 || limit > 100 {
			fail(w, 400, "limit must be between 1 and 100")
			return
		}
	}
	switch status {
	case "", "pending", "sending", "delivered", "failed", "cancelled":
	default:
		fail(w, 400, "invalid delivery status")
		return
	}
	if (target != "" && !token.MatchString(target)) || (event != "" && !validID(event)) || (cursor != "" && !validID(cursor)) {
		fail(w, 400, "expected a target name and UUIDs for event_id and cursor")
		return
	}

	query := `SELECT d.id::text, to_jsonb(d) || jsonb_build_object('target', s.target, 'active', s.disabled_at IS NULL)
 FROM events.deliveries d JOIN events.subscriptions s ON s.id=d.subscription_id WHERE true`
	args := pgx.NamedArgs{"limit": limit + 1}
	if status != "" {
		query += " AND d.status=@status"
		args["status"] = status
	}
	if target != "" {
		query += " AND s.target=@target"
		args["target"] = target
	}
	if event != "" {
		query += " AND d.event_id=@event"
		args["event"] = event
	}
	if cursor != "" {
		query += " AND (d.created_at,d.id) < (SELECT created_at,id FROM events.deliveries WHERE id=@cursor)"
		args["cursor"] = cursor
	}
	rows, err := s.DB.Query(r.Context(), query+" ORDER BY d.created_at DESC,d.id DESC LIMIT @limit", args)
	if err != nil {
		result(w, 200, nil, err)
		return
	}
	defer rows.Close()
	items := make([]json.RawMessage, 0, limit)
	var last string
	for rows.Next() {
		if len(items) == limit {
			w.Header().Set("X-Next-Cursor", last)
			break
		}
		var item json.RawMessage
		if err := rows.Scan(&last, &item); err != nil {
			result(w, 200, nil, err)
			return
		}
		items = append(items, item)
	}
	result(w, 200, items, rows.Err())
}

func (s *Service) updateResource(sql string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !validID(id) {
			fail(w, 400, "expected UUID")
			return
		}
		tag, err := s.DB.Exec(r.Context(), sql, id)
		if err == nil && tag.RowsAffected() == 0 {
			err = pgx.ErrNoRows
		}
		result(w, 200, map[string]string{"id": id}, err)
	}
}
