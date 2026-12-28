// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package spanmetricsconnector

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/spanmetricsconnector/internal/metrics"
)

// isolateTestingPB allocates immutable 32-byte scan-class spacers before
// b.RunParallel so testing.PB does not false-share a 64-byte cache line with
// freshly allocated 32-byte sync.Counter stripeArrs at GOMAXPROCS=4.
var m4PBSpacerSink [8]*[4]*uint64

func m4IsolateTestingPB() {
	for i := range m4PBSpacerSink {
		m4PBSpacerSink[i] = new([4]*uint64)
	}
}

func TestM4ModeActive(t *testing.T) {
	t.Logf(
		"counter_mode=%s concurrent_connector=%v GOMAXPROCS=%d",
		metrics.CounterMode,
		concurrentConnectorMode,
		runtime.GOMAXPROCS(0),
	)
}

func makeM4SpanBatch(serviceName string, spanNames []string, batchSize int, startIdx int, allBuckets bool) ptrace.Traces {
	// Durations that hit all 17 default explicit histogram buckets (in ms) when allBuckets is true.
	bucketDurationsMs := []time.Duration{
		1, 3, 5, 7, 9, 25, 75, 150, 300, 600, 900, 1200, 1700, 3000, 7500, 12500, 20000,
	}
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", serviceName)
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("bench-scope")

	baseStart := time.Unix(1700000000, 0)
	for i := range batchSize {
		span := ss.Spans().AppendEmpty()
		nameIdx := (startIdx + i) % len(spanNames)
		span.SetName(spanNames[nameIdx])
		span.SetKind(ptrace.SpanKindServer)
		span.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, byte(i + 1)})
		span.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, byte(i + 1)})
		span.Status().SetCode(ptrace.StatusCodeOk)
		dur := 150 * time.Millisecond
		if allBuckets {
			dur = bucketDurationsMs[i%len(bucketDurationsMs)] * time.Millisecond
		}
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(baseStart))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(baseStart.Add(dur)))
	}
	return traces
}

func makeM4Connector(t testing.TB, cfg Config, sink *consumertest.MetricsSink) *connectorImp {
	t.Helper()
	if cfg.ResourceMetricsCacheSize == 0 {
		cfg.ResourceMetricsCacheSize = defaultResourceMetricsCacheSize
	}
	if cfg.MetricsFlushInterval == 0 {
		cfg.MetricsFlushInterval = time.Minute
	}
	if cfg.Histogram.Unit == 0 {
		cfg.Histogram.Unit = metrics.Milliseconds
	}
	conn, err := newConnector(zap.NewNop(), &cfg, clockwork.NewRealClock(), "bench-instance")
	require.NoError(t, err)
	if sink != nil {
		conn.metricsConsumer = sink
	} else {
		conn.metricsConsumer = consumertest.NewNop()
	}
	return conn
}

func TestM4ConcurrentConsumeAndExport(t *testing.T) {
	sink := new(consumertest.MetricsSink)
	cfg := Config{
		AggregationTemporality:   cumulative,
		ResourceMetricsCacheSize: defaultResourceMetricsCacheSize,
		MetricsFlushInterval:     time.Minute,
		MetricsExpiration:        time.Hour,
		SeriesExpiration:         time.Hour,
		Histogram: HistogramConfig{
			Unit: metrics.Milliseconds,
		},
		Exemplars: ExemplarsConfig{
			Enabled:         true,
			MaxPerDataPoint: 5,
		},
	}
	conn := makeM4Connector(t, cfg, sink)

	spanNames := make([]string, 10)
	for i := range spanNames {
		spanNames[i] = fmt.Sprintf("op-%d", i)
	}
	batch := makeM4SpanBatch("checkout", spanNames, 10, 0, true)

	const (
		writers = 8
		iters   = 200
	)
	var done atomic.Bool
	var wg sync.WaitGroup
	ctx := context.Background()

	// Concurrent periodic exporter while writers ingest.
	var expWG sync.WaitGroup
	expWG.Go(func() {
		for !done.Load() {
			conn.exportMetrics(ctx)
			runtime.Gosched()
		}
	})

	for range writers {
		wg.Go(func() {
			for range iters {
				require.NoError(t, conn.ConsumeTraces(ctx, batch))
			}
		})
	}
	wg.Wait()
	done.Store(true)
	expWG.Wait()

	// Two final flushes move any newly created pending series into reported metrics.
	conn.exportMetrics(ctx)
	conn.exportMetrics(ctx)

	all := sink.AllMetrics()
	require.NotEmpty(t, all)
	last := all[len(all)-1]

	var totalCalls int64
	var totalHistCount uint64
	for i := 0; i < last.ResourceMetrics().Len(); i++ {
		rm := last.ResourceMetrics().At(i)
		for j := 0; j < rm.ScopeMetrics().Len(); j++ {
			sm := rm.ScopeMetrics().At(j)
			for k := 0; k < sm.Metrics().Len(); k++ {
				m := sm.Metrics().At(k)
				switch m.Type() {
				case pmetric.MetricTypeSum:
					for d := 0; d < m.Sum().DataPoints().Len(); d++ {
						totalCalls += m.Sum().DataPoints().At(d).IntValue()
					}
				case pmetric.MetricTypeHistogram:
					for d := 0; d < m.Histogram().DataPoints().Len(); d++ {
						totalHistCount += m.Histogram().DataPoints().At(d).Count()
					}
				}
			}
		}
	}

	want := int64(writers * iters * 10)
	assert.Equal(t, want, totalCalls, "calls sum mismatch under concurrent consume+export")
	assert.Equal(t, uint64(want), totalHistCount, "histogram count mismatch under concurrent consume+export")
}

func TestM4HeapAndGC(t *testing.T) {
	ctx := context.Background()
	procs := runtime.GOMAXPROCS(0)
	for _, tc := range []struct {
		name       string
		card       int
		allBuckets bool
	}{
		{name: "Card1000_1Bucket", card: 1000, allBuckets: false},
		{name: "Card1000_All17Buckets", card: 1000, allBuckets: true},
		{name: "Card5000_All17Buckets", card: 5000, allBuckets: true},
	} {
		spanNames := make([]string, tc.card)
		for i := range spanNames {
			spanNames[i] = fmt.Sprintf("op-%05d", i)
		}
		var batches []ptrace.Traces
		if tc.allBuckets {
			// Ensure every series hits all 17 default histogram buckets.
			for b := range 17 {
				batches = append(batches, makeM4SpanBatch("checkout", spanNames, tc.card, b, true))
			}
		} else {
			batches = append(batches, makeM4SpanBatch("checkout", spanNames, tc.card, 0, false))
		}

		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		conn := makeM4Connector(t, Config{
			AggregationTemporality: cumulative,
			Histogram:              HistogramConfig{Unit: metrics.Milliseconds},
		}, nil)
		for _, batch := range batches {
			require.NoError(t, conn.ConsumeTraces(ctx, batch))
		}
		// Advance pending -> zeroed -> metrics so steady-state memory is measured.
		conn.exportMetrics(ctx)
		conn.exportMetrics(ctx)

		runtime.GC()
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)

		const gcRuns = 10
		gcStart := time.Now()
		for range gcRuns {
			runtime.GC()
		}
		gcAvg := time.Since(gcStart) / gcRuns

		deltaAlloc := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		deltaInuse := int64(after.HeapInuse) - int64(before.HeapInuse)
		deltaObjs := int64(after.HeapObjects) - int64(before.HeapObjects)

		t.Logf(
			"mode=%s GOMAXPROCS=%d kind=%s card=%d delta_heap_alloc=%d B (%.1f B/series) delta_heap_inuse=%d B (%.1f B/series) live_objs_delta=%d avg_gc=%v",
			metrics.CounterMode,
			procs,
			tc.name,
			tc.card,
			deltaAlloc,
			float64(deltaAlloc)/float64(tc.card),
			deltaInuse,
			float64(deltaInuse)/float64(tc.card),
			deltaObjs,
			gcAvg,
		)
		runtime.KeepAlive(conn)
		runtime.KeepAlive(batches)
	}
}

func BenchmarkSyncCounterSpanMetrics(b *testing.B) {
	ctx := context.Background()
	const batchSize = 100

	for _, card := range []int{10, 5000} {
		b.Run(fmt.Sprintf("ConsumeTraces/Card=%d", card), func(b *testing.B) {
			spanNames := make([]string, card)
			for i := range spanNames {
				spanNames[i] = fmt.Sprintf("op-%05d", i)
			}
			conn := makeM4Connector(b, Config{
				AggregationTemporality: cumulative,
				Histogram:              HistogramConfig{Unit: metrics.Milliseconds},
			}, nil)

			// Pre-warm all series and move them out of pending into metrics.
			for offset := 0; offset < card; offset += batchSize {
				n := min(batchSize, card-offset)
				warm := makeM4SpanBatch("checkout", spanNames[offset:offset+n], n, 0, true)
				require.NoError(b, conn.ConsumeTraces(ctx, warm))
			}
			conn.exportMetrics(ctx)
			conn.exportMetrics(ctx)

			// Pre-build read-only 100-span batches covering the cardinality space.
			numBatches := max(1, card/batchSize)
			batches := make([]ptrace.Traces, numBatches)
			for i := range numBatches {
				batches[i] = makeM4SpanBatch("checkout", spanNames, batchSize, i*batchSize, true)
			}

			m4IsolateTestingPB()
			var workerID atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				idx := int(workerID.Add(1)-1) % numBatches
				for pb.Next() {
					_ = conn.ConsumeTraces(ctx, batches[idx])
					idx++
					if idx == numBatches {
						idx = 0
					}
				}
			})
		})
	}

	for _, card := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("ExportMetrics/Card=%d", card), func(b *testing.B) {
			spanNames := make([]string, card)
			for i := range spanNames {
				spanNames[i] = fmt.Sprintf("op-%05d", i)
			}
			conn := makeM4Connector(b, Config{
				AggregationTemporality: cumulative,
				Histogram:              HistogramConfig{Unit: metrics.Milliseconds},
			}, nil)
			for offset := 0; offset < card; offset += batchSize {
				n := min(batchSize, card-offset)
				warm := makeM4SpanBatch("checkout", spanNames[offset:offset+n], n, 0, true)
				require.NoError(b, conn.ConsumeTraces(ctx, warm))
			}
			conn.exportMetrics(ctx)
			conn.exportMetrics(ctx)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				conn.exportMetrics(ctx)
			}
		})
	}
}
