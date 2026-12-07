package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"

	"agentd.dev/agentd/internal/config"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func otlpExporters(ctx context.Context, cfg config.TelemetryConfig) (sdktrace.SpanExporter, sdkmetric.Reader, error) {
	endpoint, err := otlpEndpoint(cfg.OTLPEndpoint, cfg.OTLPInsecure)
	if err != nil {
		return nil, nil, err
	}
	seconds := cfg.ExportIntervalSeconds
	if seconds <= 0 {
		seconds = config.DefaultTelemetryExportIntervalSeconds
	}
	if int64(seconds) > math.MaxInt64/int64(time.Second) {
		return nil, nil, errors.New("telemetry export interval exceeds maximum duration")
	}

	traces, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint.JoinPath("v1", "traces").String()))
	if err != nil {
		return nil, nil, fmt.Errorf("create OTLP trace exporter: %w", err)
	}
	metrics, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint.JoinPath("v1", "metrics").String()))
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("create OTLP metric exporter: %w", err), traces.Shutdown(ctx))
	}
	reader := sdkmetric.NewPeriodicReader(metrics, sdkmetric.WithInterval(time.Duration(seconds)*time.Second))
	return traces, reader, nil
}

func otlpEndpoint(raw string, insecure bool) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if !strings.Contains(raw, "://") {
		scheme := "https://"
		if insecure {
			scheme = "http://"
		}
		raw = scheme + raw
	}
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.ForceQuery ||
		endpoint.RawQuery != "" || strings.Contains(raw, "#") {
		return nil, errors.New("invalid telemetry OTLP endpoint")
	}
	switch endpoint.Scheme {
	case "https":
	case "http":
		if !insecure {
			return nil, errors.New("HTTP telemetry endpoint requires otlp_insecure")
		}
	default:
		return nil, errors.New("telemetry OTLP endpoint must use HTTP or HTTPS")
	}
	return endpoint, nil
}
