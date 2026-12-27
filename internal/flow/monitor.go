package flow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Monitor runs in the publisher so lag remains visible even with a stopped
// worker. Scrapes only read cached values, never waiting for Kafka or SQL.
func (s *Service) Monitor(ctx context.Context) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(s.Brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	pending := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_pending_deliveries", Help: "Committed outbox rows awaiting publication."})
	oldest := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_oldest_delivery_seconds", Help: "Age of the oldest queued outbox row, or zero when empty."})
	failures := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_open_failures", Help: "Unresolved failed deliveries."})
	webhookFailed := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_webhook_failed", Help: "Failed webhook deliveries on active subscriptions."})
	webhookPending := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_webhook_pending", Help: "Queued or in-flight webhook deliveries."})
	webhookOverdue := prometheus.NewGauge(prometheus.GaugeOpts{Name: "eventflow_webhook_overdue_seconds", Help: "Seconds past the oldest webhook due time or expired lease."})
	lag := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "eventflow_consumer_lag", Help: "Kafka offsets remaining per group and partition."}, []string{"group", "topic", "partition"})
	up := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "eventflow_monitor_up", Help: "Whether the last collection from this source succeeded."}, []string{"source"})
	registry := prometheus.DefaultRegisterer
	if s.Tenant != "" {
		registry = prometheus.WrapRegistererWith(prometheus.Labels{"tenant": s.Tenant}, registry)
	}
	for _, metric := range []prometheus.Collector{pending, oldest, failures, webhookFailed, webhookPending, webhookOverdue, lag, up} {
		registry.MustRegister(metric)
		defer registry.Unregister(metric)
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		dbCtx, cancel := context.WithTimeout(ctx, time.Second)
		var count, age, open, failed, queued, overdue float64
		err := s.DB.QueryRow(dbCtx, `SELECT
            (SELECT count(*) FROM events.outbox),
            (SELECT greatest(0, extract(epoch FROM now() - min(queued_at))) FROM events.outbox),
            (SELECT count(*) FROM events.failures WHERE resolved_at IS NULL),
            failed, pending, overdue_seconds FROM (`+webhookQueue+`) q`).Scan(&count, &age, &open, &failed, &queued, &overdue)
		cancel()
		if err != nil {
			count, age, open = math.NaN(), math.NaN(), math.NaN()
			failed, queued, overdue = math.NaN(), math.NaN(), math.NaN()
		}
		pending.Set(count)
		oldest.Set(age)
		failures.Set(open)
		webhookFailed.Set(failed)
		webhookPending.Set(queued)
		webhookOverdue.Set(overdue)
		reportCollection(ctx, up, "postgres", err)

		kafkaCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		samples, err := s.readLag(kafkaCtx, admin)
		cancel()
		if err != nil {
			lag.Reset() // A failed read must not look like a drained queue.
		} else {
			for _, sample := range samples {
				lag.WithLabelValues(sample.group, sample.topic, strconv.Itoa(int(sample.partition))).Set(float64(sample.lag))
			}
		}
		reportCollection(ctx, up, "kafka", err)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func reportCollection(ctx context.Context, up *prometheus.GaugeVec, source string, err error) {
	if err == nil {
		up.WithLabelValues(source).Set(1)
		return
	}
	up.WithLabelValues(source).Set(0)
	if ctx.Err() == nil {
		slog.Warn("metrics collection failed", "source", source, "error", err)
	}
}

type lagSample struct {
	group, topic string
	partition    int32
	lag          int64
}

func readLag(ctx context.Context, admin *kadm.Client) ([]lagSample, error) {
	return (&Service{}).readLag(ctx, admin)
}
func (s *Service) readLag(ctx context.Context, admin *kadm.Client) ([]lagSample, error) {
	topics := make([]string, 0, len(Consumers))
	for _, topic := range Consumers {
		topics = append(topics, s.scope(topic))
	}
	starts, err := admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	if err := starts.Error(); err != nil {
		return nil, err
	}
	ends, err := admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}

	var samples []lagSample
	for role, topic := range Consumers {
		topic = s.scope(topic)
		group := s.scope(consumerGroup(role))
		commits, err := admin.FetchOffsets(ctx, group)
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			return nil, err
		}
		if err := commits.Error(); err != nil {
			return nil, err
		}
		if len(ends[topic]) == 0 || len(ends[topic]) != len(starts[topic]) {
			return nil, fmt.Errorf("missing offsets for %s", topic)
		}
		for p, end := range ends[topic] {
			start, ok := starts.Lookup(topic, p)
			if !ok || start.Offset < 0 || end.Offset < start.Offset {
				return nil, fmt.Errorf("inconsistent offsets for %s partition %d", topic, p)
			}
			// Match ConsumeResetOffset(AtStart) on a fresh group or after retention.
			// A commit made after the end snapshot may already be ahead of it.
			commit, _ := commits.Lookup(topic, p)
			remaining := max(0, end.Offset-max(start.Offset, commit.At))
			samples = append(samples, lagSample{group, topic, p, remaining})
		}
	}
	return samples, nil
}
