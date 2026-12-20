package flow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"golang.org/x/sync/errgroup"
)

// Run starts one deployable role or all roles for local development.
func (s *Service) Run(ctx context.Context, role, addr, key, admin string, rate int) error {
	if role == "gateway" || role == "all" {
		if key == "" || admin == "" || rate <= 0 {
			return errors.New("set API_KEY, ADMIN_KEY and a positive RATE_LIMIT")
		}
	} else {
		key = ""
	}
	ln, err := listenHTTP(addr, key != "")
	if err != nil {
		return err
	}
	defer ln.Close()
	group, ctx := errgroup.WithContext(ctx)
	if role == "publisher" || role == "all" {
		group.Go(func() error { return s.Publish(ctx) })
		group.Go(func() error { return s.Monitor(ctx) })
	}
	for worker := range Consumers {
		if role == worker || role == "all" {
			group.Go(func() error { return s.Consume(ctx, worker) })
		}
	}
	if _, ok := Consumers[role]; !ok && role != "all" && role != "publisher" && role != "gateway" {
		return fmt.Errorf("unknown role %q", role)
	}
	if s.Redis != nil {
		group.Go(func() error { return s.publishChanges(ctx) })
	}
	srv := http.Server{Handler: s.Handler(ctx, key, admin, rate), ReadTimeout: 6 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second}
	group.Go(func() error {
		slog.Info("listening", "role", role, "address", ln.Addr().String())
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		<-ctx.Done()
		stop, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		return srv.Shutdown(stop)
	})
	return group.Wait()
}
