package flow

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

func NewCache(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 150 * time.Millisecond, ReadTimeout: 150 * time.Millisecond, WriteTimeout: 150 * time.Millisecond, MaxRetries: -1, ContextTimeoutEnabled: true})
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

func (l *limiter) allow(ctx context.Context, c *redis.Client) bool {
	now := time.Now()
	if c != nil {
		n, err := bucket.Run(ctx, c, []string{"eventflow:quota"}, now.UnixMilli(), l.rate).Int()
		if err == nil {
			return n == 1
		}
	}
	// Keep a per-process limit if Redis is temporarily unavailable.
	cacheOps.WithLabelValues("local_limit").Inc()
	l.mu.Lock()
	defer l.mu.Unlock()
	now = time.Now()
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
		s.Redis.Del(ctx, keys...)
	}
}

func (s *Service) cached(ctx context.Context, key string, bypass bool, query, id string) (json.RawMessage, error) {
	if s.Redis != nil && !bypass {
		if data, err := s.Redis.Get(ctx, key).Bytes(); err == nil && json.Valid(data) {
			cacheOps.WithLabelValues("hit").Inc()
			return data, nil
		}
	}
	cacheOps.WithLabelValues("miss").Inc()
	var data []byte
	if err := s.DB.QueryRow(ctx, query, id).Scan(&data); err != nil {
		return nil, err
	}
	if s.Redis != nil && !bypass {
		s.Redis.Set(ctx, key, data, 2*time.Second)
	}
	return data, nil
}
