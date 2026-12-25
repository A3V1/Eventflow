package flow

import (
	"context"
	"crypto/subtle"
	"net/http"
	"sync"
)

func (s *Service) scope(name string) string {
	if s.Tenant == "" {
		return name
	}
	return "tenant." + s.Tenant + "." + name
}

type Account struct {
	Service    *Service
	Key, Admin string
	Rate       int
	Daily      int64
}

type gateway struct {
	Account
	api   *http.ServeMux
	limit limiter
	start sync.Once
	feed  orderFeed
}

type gateways []*gateway

func (gs gateways) authenticate(key []byte) *gateway {
	for _, g := range gs {
		if len(key) > 0 && subtle.ConstantTimeCompare(key, []byte(g.Key)) == 1 {
			return g
		}
	}
	return nil
}

// Charge one authenticated request or WebSocket connection. PostgreSQL
// serializes increments across replicas, even during a Redis outage.
func (g *gateway) admit(ctx context.Context) (int, string) {
	if !g.limit.allow(ctx, g.Service) {
		return 429, "rate limit exceeded"
	}
	if g.Daily > 0 {
		tag, err := g.Service.DB.Exec(ctx, `INSERT INTO events.request_usage AS u(day,used)
 VALUES ((now() AT TIME ZONE 'UTC')::date,1)
 ON CONFLICT(day) DO UPDATE SET used=u.used+1 WHERE u.used<$1`, g.Daily)
		if err != nil {
			return 503, "quota unavailable"
		}
		if tag.RowsAffected() == 0 {
			return 429, "daily quota exceeded"
		}
	}
	return 0, ""
}
