package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

func Topics() []string {
	names := []string{deadTopic}
	for _, topic := range Consumers {
		names = append(names, topic)
	}
	return names
}

// Provision creates the local single-broker topology. Existing topics keep
// their configured partition count and replication factor.
func Provision(ctx context.Context, brokers []string) error {
	return (&Service{Brokers: brokers}).Provision(ctx)
}

func (s *Service) Provision(ctx context.Context) error {
	brokers := s.Brokers
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 30000
	for _, topic := range Topics() {
		req.Topics = append(req.Topics, kmsg.CreateTopicsRequestTopic{Topic: s.scope(topic), NumPartitions: 4, ReplicationFactor: 1})
	}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	for _, result := range resp.Topics {
		if err := kerr.ErrorForCode(result.ErrorCode); err != nil && err != kerr.TopicAlreadyExists {
			return fmt.Errorf("%s: %w", result.Topic, err)
		}
	}
	return nil
}

func wait(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// Workers and the relay should notice a restarted local broker promptly.
// Stagger retries so every role doesn't reconnect at the same instant.
func brokerBackoff(failures int) time.Duration {
	ceiling := 250 * time.Millisecond << min(2, max(0, failures-1))
	return ceiling - rand.N(ceiling/4)
}

func (s *Service) brokerClient(opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append(opts, kgo.SeedBrokers(s.Brokers...),
		kgo.DialTimeout(time.Second), kgo.RetryBackoffFn(brokerBackoff))...)
}

func (s *Service) Publish(ctx context.Context) error {
	client, err := s.brokerClient(kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(12*time.Second))
	if err != nil {
		return err
	}
	defer client.Close()
	for ctx.Err() == nil {
		n, err := s.publishBatch(ctx, client)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			slog.Error("outbox batch retained", "error", err)
			activity.WithLabelValues("publisher", "error").Inc()
			wait(ctx, time.Second)
		} else if n == 0 {
			wait(ctx, 50*time.Millisecond)
		} else {
			s.changed.Store(true)
			activity.WithLabelValues("publisher", "sent").Add(float64(n))
		}
	}
	return nil
}

// Serialize relay batches to preserve partition key order across replicas.
// A crash after Kafka acknowledgement but before DELETE causes redelivery.
func (s *Service) publishBatch(ctx context.Context, client *kgo.Client) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 16*time.Second)
	defer cancel()
	var records []*kgo.Record
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(893041)").Scan(&locked); err != nil || !locked {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT o.seq,h.topic,h.partition_key,h.envelope,o.traceparent
   FROM events.outbox o JOIN events.history h ON h.id=o.event_id ORDER BY o.seq LIMIT 64 FOR UPDATE OF o`)
		if err != nil {
			return err
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			var key, parent string
			r := &kgo.Record{}
			if err = rows.Scan(&id, &r.Topic, &key, &r.Value, &parent); err != nil {
				return err
			}
			r.Topic = s.scope(r.Topic)
			r.Key = []byte(key)
			// A batch can contain unrelated orders. Keep each record on its own trace.
			source := propagationFormat.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
			child, span := otel.Tracer("eventflow").Start(source, "publish "+r.Topic,
				trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
			defer span.End()
			r.Context = child
			r.Headers = []kgo.RecordHeader{{Key: "traceparent", Value: []byte(traceParent(child))}}
			records = append(records, r)
			ids = append(ids, id)
		}
		if err = rows.Err(); err != nil || len(ids) == 0 {
			return err
		}
		results := client.ProduceSync(ctx, records...)
		for _, result := range results {
			if result.Err != nil {
				span := trace.SpanFromContext(result.Record.Context)
				span.RecordError(result.Err)
				span.SetStatus(codes.Error, "Kafka publish failed")
			}
		}
		if err = results.FirstErr(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "DELETE FROM events.outbox WHERE seq=ANY($1)", ids)
		return err
	})
	return len(records), err
}

func consumerGroup(role string) string { return "eventflow-v1-" + role }

func (s *Service) Consume(ctx context.Context, role string) error {
	topic, ok := Consumers[role]
	if !ok {
		return fmt.Errorf("unknown worker %q", role)
	}
	for ctx.Err() == nil {
		client, err := s.brokerClient(kgo.ConsumerGroup(s.scope(consumerGroup(role))),
			kgo.ConsumeTopics(s.scope(topic)), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
			kgo.SessionTimeout(12*time.Second), kgo.HeartbeatInterval(3*time.Second))
		if err != nil {
			return err
		}
		rejoin, err := s.consumeSession(ctx, client, role)
		client.CloseAllowingRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if !rejoin {
			return err
		}
		slog.Warn("offset commit failed, rejoining group", "role", role, "error", err)
		activity.WithLabelValues(role, "rejoin").Inc()
		wait(ctx, time.Second)
	}
	return nil
}

// A failed commit may already have reached Kafka. Rejoin with a fresh client
// at the durable offset. The inbox absorbs any redelivered business effects.
func (s *Service) consumeSession(ctx context.Context, client *kgo.Client, role string) (rejoin bool, err error) {
	for ctx.Err() == nil {
		fetch := client.PollRecords(ctx, 32)
		for _, e := range fetch.Errors() {
			if ctx.Err() == nil {
				slog.Warn("fetch failed", "topic", e.Topic, "error", e.Err)
			}
		}
		// Parallelize across partitions only. Never advance past an unpersisted error.
		group, gctx := errgroup.WithContext(ctx)
		group.SetLimit(8)
		var last []*kgo.Record
		fetch.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			last = append(last, p.Records[len(p.Records)-1])
			group.Go(func() error {
				if len(p.Records) > 1 {
					err := s.deliverBatch(gctx, role, p.Records)
					if err == nil || gctx.Err() != nil {
						return err
					}
					// The transaction rolled back or its outcome is uncertain.
					// Replay in order to isolate the failed record for the DLQ.
					activity.WithLabelValues(role, "batch_fallback").Inc()
				}
				for _, r := range p.Records {
					if err := s.deliver(gctx, role, r); err != nil {
						return err
					}
				}
				return nil
			})
		})
		if err := group.Wait(); err != nil {
			return false, err
		}
		if len(last) > 0 {
			if err := client.CommitRecords(ctx, last...); err != nil {
				var network net.Error
				retry := errors.As(err, &network) || kerr.IsRetriable(err) ||
					errors.Is(err, kerr.IllegalGeneration) || errors.Is(err, kerr.UnknownMemberID) ||
					errors.Is(err, kerr.RebalanceInProgress)
				return retry, err
			}
		}
		client.AllowRebalance()
		if len(fetch.Errors()) > 0 {
			wait(ctx, 500*time.Millisecond)
		}
	}
	return false, nil
}

const attempts = 4

func consumerSpan(ctx context.Context, role string, r *kgo.Record) (context.Context, trace.Span) {
	carrier := propagation.MapCarrier{}
	for _, h := range r.Headers {
		if h.Key == "traceparent" {
			carrier.Set(h.Key, string(h.Value))
		}
	}
	return otel.Tracer("eventflow").Start(propagationFormat.Extract(ctx, carrier), role+" consume",
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
}

func (s *Service) deliverBatch(ctx context.Context, role string, records []*kgo.Record) error {
	op, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	batch := make([]delivery, len(records))
	for i, r := range records {
		child, span := consumerSpan(op, role, r)
		defer span.End()
		batch[i] = delivery{body: r.Value, parent: traceParent(child)}
	}
	err := s.apply(op, strings.TrimPrefix(records[0].Topic, s.scope("")), batch)
	if err == nil {
		activity.WithLabelValues(role, "handled").Add(float64(len(batch)))
	}
	return err
}

func (s *Service) deliver(ctx context.Context, role string, r *kgo.Record) error {
	ctx, span := consumerSpan(ctx, role, r)
	defer span.End()
	batch := []delivery{{body: r.Value, parent: traceParent(ctx)}}
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			activity.WithLabelValues(role, "retry").Inc()
			if err = wait(ctx, (100*time.Millisecond<<i)+time.Duration(rand.IntN(100))*time.Millisecond); err != nil {
				return err
			}
		}
		op, cancel := context.WithTimeout(ctx, 4*time.Second)
		err = s.apply(op, strings.TrimPrefix(r.Topic, s.scope("")), batch)
		cancel()
		if err == nil {
			activity.WithLabelValues(role, "handled").Inc()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		span.RecordError(err)
		slog.Warn("delivery failed", "role", role, "attempt", i+1, "offset", r.Offset, "error", err, "trace", span.SpanContext().TraceID())
	}
	op, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = s.quarantine(op, r, err); err != nil {
		return fmt.Errorf("cannot persist failed delivery: %w", err)
	}
	s.changed.Store(true)
	activity.WithLabelValues(role, "dead_letter").Inc()
	span.SetStatus(codes.Error, "delivery quarantined")
	return nil
}

func (s *Service) quarantine(ctx context.Context, r *kgo.Record, cause error) error {
	topic := strings.TrimPrefix(r.Topic, s.scope(""))
	var e Event
	_ = json.Unmarshal(r.Value, &e)
	var candidate *string
	if validID(e.ID) {
		candidate = &e.ID
	}
	source := fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset)
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		id := uuid.NewString()
		// Only attach a replayable ID to a matching, trusted envelope.
		var original []byte
		err := tx.QueryRow(ctx, "SELECT envelope FROM events.history WHERE id=$1 AND topic=$2", candidate, topic).Scan(&original)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if string(original) != string(r.Value) || len(original) == 0 {
			candidate = nil
		}
		tag, err := tx.Exec(ctx, `INSERT INTO events.failures(id,event_id,topic,source,payload,message,attempts)
   VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(source) DO NOTHING`, id, candidate, topic, source, append([]byte{}, r.Value...), cause.Error(), attempts)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		data, err := json.Marshal(map[string]any{"event_id": candidate, "source": source, "attempts": attempts})
		if err != nil {
			return err
		}
		return emit(ctx, tx, Event{ID: id, Kind: "delivery.failed", Entity: id, Reason: cause.Error(), Data: data})
	})
}
