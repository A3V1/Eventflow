package flow

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisOutageAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b redisCircuit
		ctx := t.Context()
		refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}
		if err := b.run(ctx, func() error { return refused }); err != refused {
			t.Fatal(err)
		}
		blocked := func() {
			t.Helper()
			if err := b.run(ctx, func() error { t.Fatal("unexpected Redis call"); return nil }); err != errCacheUnavailable {
				t.Fatalf("expected immediate fallback, got %v", err)
			}
		}
		blocked()
		time.Sleep(500 * time.Millisecond)
		// Hold the only probe open. Other requests must not wait for it.
		release := make(chan struct{})
		go func() {
			if err := b.run(ctx, func() error { <-release; return io.EOF }); err != io.EOF {
				t.Errorf("probe error = %v", err)
			}
		}()
		synctest.Wait()
		blocked()
		close(release)
		synctest.Wait()
		blocked()
		time.Sleep(500 * time.Millisecond)
		// Even a missing key proves Redis is answering again.
		if err := b.run(ctx, func() error { return redis.Nil }); err != redis.Nil {
			t.Fatal(err)
		}
		if err := b.run(ctx, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRedisCallerErrorsAndLocalQuota(t *testing.T) {
	s := &Service{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s.cache.run(ctx, func() error { return ctx.Err() })
	for _, reply := range []error{redis.Nil, errors.New("invalid command"), io.ErrUnexpectedEOF} {
		if err := s.cache.run(t.Context(), func() error { return reply }); err != reply {
			t.Fatalf("unexpected fallback for %v", reply)
		}
	}
	s.Redis = NewCache("127.0.0.1:0")
	defer s.Redis.Close()
	quota := limiter{rate: 1}
	if !quota.allow(t.Context(), s) || quota.allow(t.Context(), s) {
		t.Fatal("local token bucket must still limit during an outage")
	}
}

func TestRedisPoolAfterRestart(t *testing.T) {
	server := miniredis.RunT(t)
	s := Service{Redis: NewCache(server.Addr())}
	defer s.Redis.Close()
	ctx := t.Context()
	// Hold several sockets at once to mimic an idle pool after a burst.
	conns := make([]*redis.Conn, 8)
	for i := range conns {
		conns[i] = s.Redis.Conn()
		if err := conns[i].Ping(ctx).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for _, conn := range conns {
		conn.Close()
	}
	server.Close()
	ping := func() error { return s.Redis.Ping(ctx).Err() }
	if err := s.cache.run(ctx, ping); err == nil {
		t.Fatal("ping succeeded during outage")
	}
	time.Sleep(2100 * time.Millisecond)
	if err := server.Restart(); err != nil {
		t.Fatal(err)
	}
	if err := s.cache.run(ctx, ping); err != nil {
		t.Fatalf("first probe after restart failed: %v", err)
	}
	quota := limiter{rate: 10}
	if !quota.allow(ctx, &s) || !server.Exists("eventflow:quota") {
		t.Fatal("shared quota did not resume")
	}
}
