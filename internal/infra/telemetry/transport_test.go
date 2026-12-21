package telemetry

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestTransportMetrics_Resilience(t *testing.T) {
	t.Parallel()
	type in struct {
		record func(*testing.T, *TransportMetrics)
	}
	type out struct {
		assert func(*testing.T, metricdata.Metrics)
	}
	counter := func(name string, attrs ...attribute.KeyValue) out {
		return out{assert: func(t *testing.T, m metricdata.Metrics) {
			require.Equal(t, name, m.Name)
			data := m.Data.(metricdata.Sum[int64])
			require.True(t, data.IsMonotonic)
			require.Len(t, data.DataPoints, 1)
			require.EqualValues(t, 1, data.DataPoints[0].Value)
			require.Equal(t, attribute.NewSet(attrs...), data.DataPoints[0].Attributes)
		}}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "retry",
			in:   in{record: func(t *testing.T, m *TransportMetrics) { m.RetryAttempt(t.Context(), "kafka.publish", "retry") }},
			out:  counter("tripgo.retry.attempts", attribute.String("operation", "kafka.publish"), attribute.String("outcome", "retry")),
		},
		{
			name: "limiter",
			in: in{record: func(t *testing.T, m *TransportMetrics) {
				m.RateLimitDecision(t.Context(), "push.request_position", "throttled")
			}},
			out: counter("tripgo.ratelimit.decisions", attribute.String("operation", "push.request_position"), attribute.String("result", "throttled")),
		},
		{
			name: "breaker",
			in:   in{record: func(t *testing.T, m *TransportMetrics) { m.BreakerTransition(t.Context(), "closed", "open") }},
			out:  counter("tripgo.circuit_breaker.transitions", attribute.String("from", "closed"), attribute.String("to", "open")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			m, err := newTransportMetrics(provider.Meter("test"))
			require.NoError(t, err)
			tt.in.record(t, m)
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			require.NoError(t, provider.Shutdown(t.Context()))
			require.Len(t, rm.ScopeMetrics, 1)
			require.Len(t, rm.ScopeMetrics[0].Metrics, 1)
			tt.out.assert(t, rm.ScopeMetrics[0].Metrics[0])
		})
	}
}
