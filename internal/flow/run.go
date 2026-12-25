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
	return RunAccounts(ctx, role, addr, []Account{{Service: s, Key: key, Admin: admin, Rate: rate}})
}

func RunAccounts(ctx context.Context, role, addr string, accounts []Account) error {
	public := role == "gateway" || role == "all"
	for i, a := range accounts {
		if public {
			if a.Key == "" || a.Admin == "" || a.Rate <= 0 {
				return errors.New("set API_KEY, ADMIN_KEY and a positive RATE_LIMIT")
			}
		} else {
			accounts[i].Key = ""
		}
	}
	ln, err := listenHTTP(addr, public)
	if err != nil {
		return err
	}
	defer ln.Close()
	group, ctx := errgroup.WithContext(ctx)
	for _, a := range accounts {
		s := a.Service
		if role == "publisher" || role == "all" {
			group.Go(func() error { return s.Publish(ctx) })
			group.Go(func() error { return s.Monitor(ctx) })
			if len(s.Targets) > 0 {
				group.Go(func() error { return s.webhooks(ctx) })
			}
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
	}
	srv := http.Server{Handler: Handler(ctx, accounts), ReadTimeout: 6 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second}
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
