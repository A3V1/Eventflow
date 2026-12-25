package flow

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewCache(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr: addr, MaxRetries: -1, ContextTimeoutEnabled: true,
		DialTimeout: 150 * time.Millisecond, ReadTimeout: 150 * time.Millisecond, WriteTimeout: 150 * time.Millisecond,
		// Expire pre-outage sockets together instead of letting the breaker
		// rediscover one dead connection per probe after a busy sale.
		ConnMaxIdleTime: 2 * time.Second,
	})
}

var errCacheUnavailable = errors.New("waiting to retry Redis")

// Share a short circuit breaker across the limiter and cache in this role.
// After a connection failure only one caller tries Redis again. Other
// callers keep using the local quota or PostgreSQL without waiting on I/O.
type redisCircuit struct {
	mu      sync.Mutex
	retryAt time.Time
	probing bool
}

func (b *redisCircuit) run(ctx context.Context, op func() error) error {
	b.mu.Lock()
	probe := !b.retryAt.IsZero()
	if probe {
		if b.probing || time.Now().Before(b.retryAt) {
			b.mu.Unlock()
			return errCacheUnavailable
		}
		b.probing = true
	}
	b.mu.Unlock()

	err := op()
	if !probe && err == nil {
		return nil
	}
	// An ordinary cache miss, a Redis reply such as NOSCRIPT, or a
	// cancelled request does not indicate a transport outage.
	var network net.Error
	failed := ctx.Err() == nil && (errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF))
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probing = false
		b.retryAt = time.Time{}
	}
	if failed && b.retryAt.IsZero() {
		b.retryAt = time.Now().Add(500 * time.Millisecond)
	}
	return err
}

var bucket = redis.NewScript(`
local state=redis.call('HMGET',KEYS[1],'time','tokens')
local now=tonumber(ARGV[1])
local capacity=tonumber(ARGV[2])
local elapsed=math.max(0,now-tonumber(state[1] or now))
local tokens=math.min(capacity,tonumber(state[2] or capacity)+elapsed*capacity/1000)
local ok=0
if tokens>=1 then
 tokens=tokens-1
 ok=1
end
redis.call('HSET',KEYS[1],'time',now,'tokens',tokens)
redis.call('PEXPIRE',KEYS[1],2000)
return ok
`)

type limiter struct {
	mu   sync.Mutex
	last time.Time
	left float64
	rate int
}

func (l *limiter) allow(ctx context.Context, s *Service) bool {
	if s.Redis != nil {
		var n int
		err := s.cache.run(ctx, func() error {
			var err error
			n, err = bucket.Run(ctx, s.Redis, []string{s.scope("eventflow:quota")}, time.Now().UnixMilli(), l.rate).Int()
			return err
		})
		if err == nil {
			return n == 1
		}
	}
	// Keep a per-process limit if Redis is temporarily unavailable.
	cacheOps.WithLabelValues("local_limit").Inc()
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	cap := float64(l.rate)
	l.left = min(cap, l.left+now.Sub(l.last).Seconds()*cap)
	l.last = now
	if l.left < 1 {
		return false
	}
	l.left--
	return true
}

func (s *Service) invalidate(ctx context.Context, keys ...string) {
	if s.Redis != nil {
		for i := range keys {
			keys[i] = s.scope(keys[i])
		}
		s.cache.run(ctx, func() error { return s.Redis.Del(ctx, keys...).Err() })
	}
}

func (s *Service) cached(ctx context.Context, key string, bypass bool, query, id string) (json.RawMessage, error) {
	key = s.scope(key)
	var data []byte
	if s.Redis != nil && !bypass {
		err := s.cache.run(ctx, func() error {
			var err error
			data, err = s.Redis.Get(ctx, key).Bytes()
			return err
		})
		if err == nil && json.Valid(data) {
			cacheOps.WithLabelValues("hit").Inc()
			return data, nil
		}
	}
	cacheOps.WithLabelValues("miss").Inc()
	if err := s.DB.QueryRow(ctx, query, id).Scan(&data); err != nil {
		return nil, err
	}
	if s.Redis != nil && !bypass {
		s.cache.run(ctx, func() error { return s.Redis.Set(ctx, key, data, 2*time.Second).Err() })
	}
	return data, nil
}
