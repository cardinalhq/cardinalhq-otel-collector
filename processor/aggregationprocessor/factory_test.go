// Copyright 2024-2025 CardinalHQ, Inc
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aggregationprocessor

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/processor"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"

	"github.com/cardinalhq/cardinalhq-otel-collector/processor/aggregationprocessor/internal/metadata"
	"github.com/cardinalhq/oteltools/pkg/translate"
)

// Aggregated datapoints are removed from the incoming batch, so whatever is
// still held when the collector stops must be sent on, not dropped.
func TestShutdownEmitsPendingAggregations(t *testing.T) {
	next := &MockMetricsConsumer{}
	settings := processor.Settings{
		ID: component.NewID(metadata.Type),
		TelemetrySettings: component.TelemetrySettings{
			Logger:         zap.NewNop(),
			MeterProvider:  metricnoop.NewMeterProvider(),
			TracerProvider: tracenoop.NewTracerProvider(),
		},
	}
	factory := NewFactory()
	p, err := factory.CreateMetrics(context.Background(), settings, factory.CreateDefaultConfig(), next)
	require.NoError(t, err)
	require.NoError(t, p.Start(context.Background(), nil))

	now := pcommon.NewTimestampFromTime(time.Now())
	md := pmetric.NewMetrics()
	metrics := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics()
	requests := metrics.AppendEmpty()
	requests.SetName("requests")
	requests.SetEmptySum().SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	for range 2 {
		dp := requests.Sum().DataPoints().AppendEmpty()
		dp.SetTimestamp(now)
		dp.SetIntValue(3)
		dp.Attributes().PutBool(translate.CardinalFieldAggregate, true)
	}
	load := metrics.AppendEmpty()
	load.SetName("load")
	dp := load.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetTimestamp(now)
	dp.SetDoubleValue(0.5)
	dp.Attributes().PutBool(translate.CardinalFieldAggregate, true)

	require.NoError(t, p.ConsumeMetrics(context.Background(), md))
	for _, got := range next.ConsumedMetrics {
		require.Zero(t, got.DataPointCount(), "the window is still open")
	}
	next.ConsumedMetrics = nil

	require.NoError(t, p.Shutdown(context.Background()))

	require.Len(t, next.ConsumedMetrics, 2)
	for _, got := range next.ConsumedMetrics {
		m := got.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
		switch m.Name() {
		case "requests":
			assert.Equal(t, int64(6), m.Sum().DataPoints().At(0).IntValue())
		case "load":
			assert.InDelta(t, 0.5, m.Gauge().DataPoints().At(0).DoubleValue(), 0)
		default:
			t.Errorf("unexpected metric %q", m.Name())
		}
	}
}
