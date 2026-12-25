package flow

import (
	"embed"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

//go:embed console/*
var console embed.FS

// Only the static shell is public. Data and recovery operations go through
// the same authentication and rate limiting as other gateway clients.
func serveConsole(mux *http.ServeMux) {
	for path, file := range map[string]string{"/{$}": "index.html", "/dashboard.css": "dashboard.css", "/dashboard.js": "dashboard.js", "/mark.svg": "mark.svg", "/theme.js": "theme.js", "/workspace.css": "workspace.css"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Security-Policy", "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; object-src 'none'")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("Referrer-Policy", "no-referrer")
			http.ServeFileFS(w, r, console, "console/"+file)
		})
	}
}

// Read all overview counters and the short live feed from a single snapshot.
const dashboardView = `SELECT jsonb_build_object(
 'stock',(SELECT stock FROM inventory.products WHERE sku='flash'),
 'total',(SELECT count(*) FROM sales.checkouts),
 'confirmed',(SELECT count(*) FROM sales.checkouts WHERE status='confirmed'),
 'processed',(SELECT count(*) FROM events.processed),
 'queued',(SELECT count(*) FROM events.outbox),
 'failures',(SELECT count(*) FROM events.failures WHERE resolved_at IS NULL),
 'replays',(SELECT count(*) FROM events.replays),
 'feed',(SELECT coalesce(jsonb_agg(to_jsonb(e) ORDER BY e.seq DESC),'[]') FROM (
  SELECT h.seq,h.id,h.entity,h.envelope->>'kind' AS kind,h.envelope->>'type' AS name,
   h.topic,h.created_at,p.processed_at
  FROM events.history h LEFT JOIN events.processed p ON p.event_id=h.id
  ORDER BY h.seq DESC LIMIT 30
 ) e)
)`

const orderList = `SELECT coalesce(jsonb_agg(to_jsonb(o) ORDER BY o.created_at DESC,o.id DESC),'[]')
FROM (
 SELECT c.id,c.created_at,c.status,c.quantity,c.sku,c.simulation AS payment,c.reason,
 p.state AS payment_status,
 EXISTS(SELECT FROM events.history h JOIN events.failures f ON f.event_id=h.id
  WHERE h.entity=c.id::text AND h.topic<>'events.raw' AND f.resolved_at IS NULL) AS failed
 FROM sales.checkouts c LEFT JOIN billing.payments p ON p.order_id=c.id
 WHERE ($1='' OR c.status=$1) AND starts_with(c.id::text,$2)
 AND ($3='' OR starts_with(c.request_key,'sale.'||$3||'.'))
 ORDER BY c.created_at DESC,c.id DESC LIMIT $4 OFFSET $5
) o`

func (s *Service) listOrders(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	offset, err := strconv.Atoi(q.Get("offset"))
	if q.Get("offset") == "" {
		offset, err = 0, nil
	}
	search := strings.ToLower(strings.TrimSpace(q.Get("search")))
	sale := q.Get("sale")
	if err != nil || offset < 0 || offset > 1000000 || len(search) > 36 || (sale != "" && !validID(sale)) {
		fail(w, 400, "invalid order filter")
		return
	}
	limit := 25
	if sale != "" {
		limit = 150
	}
	var data json.RawMessage
	err = s.DB.QueryRow(r.Context(), orderList, q.Get("status"), search, sale, limit, offset).Scan(&data)
	result(w, 200, data, err)
}
