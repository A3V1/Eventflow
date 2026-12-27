package flow

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
)

var (
	webhookHTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "eventflow_webhook_http_seconds", Help: "Duration of outbound webhook HTTP attempts, including retries.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 6},
	}, []string{"tenant", "result"})
	activity      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "eventflow_events_total", Help: "Event processing attempts by role and result."}, []string{"role", "result"})
	requests      = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "eventflow_http_seconds", Help: "Gateway latency by route and HTTP status."}, []string{"route", "status"})
	cacheOps      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "eventflow_cache_total", Help: "Cache reads and limiter fallback."}, []string{"result"})
	liveClients   = promauto.NewGauge(prometheus.GaugeOpts{Name: "eventflow_live_clients", Help: "Authenticated WebSocket clients watching orders."})
	liveSnapshots = promauto.NewCounter(prometheus.CounterOpts{Name: "eventflow_live_snapshots_total", Help: "Order snapshots read from PostgreSQL for all connected viewers."})
)

func Tracing(ctx context.Context, role, endpoint string) (func(context.Context) error, error) {
	options := []sdk.TracerProviderOption{sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "eventflow-"+role)))}
	if endpoint != "" {
		exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
		if err != nil {
			return nil, err
		}
		options = append(options, sdk.WithBatcher(exp))
	}
	provider := sdk.NewTracerProvider(options...)
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}
