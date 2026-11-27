package gateway

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

type Metrics struct {
	Registry  *prometheus.Registry
	Tools     *prometheus.HistogramVec
	Upstreams *prometheus.HistogramVec
	Failures  *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	m := &Metrics{
		Registry:  prometheus.NewRegistry(),
		Tools:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "gateway_tool_duration_seconds", Help: "Tool execution latency.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 16)}, []string{"tenant", "tool"}),
		Upstreams: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "gateway_upstream_duration_seconds", Help: "Upstream attempt latency.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 16)}, []string{"tenant", "service", "protocol"}),
		Failures:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "gateway_tool_errors_total", Help: "Tool execution errors."}, []string{"tenant", "tool"}),
	}
	m.Registry.MustRegister(m.Tools, m.Upstreams, m.Failures)
	return m
}

func (m *Metrics) Start(ctx context.Context, name string) (context.Context, func()) {
	ctx, span := otel.Tracer("gateway").Start(ctx, name)
	return ctx, func() { span.End() }
}

func (m *Metrics) Record(t Tool, out Result, elapsed time.Duration) {
	m.Tools.WithLabelValues(t.Service.Tenant, t.Name).Observe(elapsed.Seconds())
	if out.Code != "" {
		m.Failures.WithLabelValues(t.Service.Tenant, t.Name).Inc()
	}
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

func InitTelemetry(ctx context.Context, component string) (func(context.Context) error, error) {
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	provider := trace.NewTracerProvider(trace.WithBatcher(exporter), trace.WithResource(resource.NewSchemaless(resource.Default().Attributes()...)))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return provider.Shutdown, nil
}
