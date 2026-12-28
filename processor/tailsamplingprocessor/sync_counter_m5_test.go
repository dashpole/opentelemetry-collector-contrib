// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package tailsamplingprocessor

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/tailsamplingprocessor/internal/metadata"
)

var m5PBSpacerSink [8]*[4]*uint64

func m5IsolateTestingPB() {
	for i := range m5PBSpacerSink {
		m5PBSpacerSink[i] = new([4]*uint64)
	}
}

func TestM5ModeActive(t *testing.T) {
	t.Logf(
		"traces_on_memory_mode=%s sizeof(tracesOnMemoryCounter)=%d GOMAXPROCS=%d",
		tracesOnMemoryMode,
		unsafe.Sizeof(tracesOnMemoryCounter{}),
		runtime.GOMAXPROCS(0),
	)
}

// TestTracesOnMemoryClamp verifies that:
// 1. Direct clamping: if an unclamped counter reads negative, Load() clamps to 0
//    in synccounter mode (whereas baseline atomic.Int64 returns the raw value).
// 2. Concurrent +1/-1 updates across distinct Ps never cause Load() to return
//    negative, quiescent Load() returns exact 0, and unclamped sync.Counter.Value()
//    can transiently observe negative sums when P_inc < P_dec (Value scans
//    stripe P_inc at t1 then stripe P_dec at t2 > t1, reading I(t1) - D(t2) < 0).
func TestTracesOnMemoryClamp(t *testing.T) {
	t.Run("direct_clamp_behavior", func(t *testing.T) {
		var c tracesOnMemoryCounter
		c.Add(-5)
		assert.Equal(t, int64(-5), c.rawValue())
		if tracesOnMemoryMode == "synccounter" {
			assert.Equal(t, int64(0), c.Load(), "synccounter Load() must clamp negative values to 0")
		} else {
			assert.Equal(t, int64(-5), c.Load(), "baseline atomic.Int64 has no clamp")
		}
	})

	t.Run("concurrent_cross_p_updates", func(t *testing.T) {
		var ctr tracesOnMemoryCounter

		procs := runtime.GOMAXPROCS(0)
		pairs := min(8, max(1, procs/2))
		pinThreads := procs >= 2*pairs
		const iters = 100000
		var done atomic.Bool
		var observedRawNeg atomic.Int64
		var observedClampedNeg atomic.Int64

		var readerWG sync.WaitGroup
		readers := min(4, max(1, procs/4))
		for range readers {
			readerWG.Go(func() {
				for iter := 0; !done.Load(); iter++ {
					if ctr.rawValue() < 0 {
						observedRawNeg.Add(1)
					}
					if ctr.Load() < 0 {
						observedClampedNeg.Add(1)
					}
					if iter&1023 == 1023 {
						runtime.Gosched()
					}
				}
			})
		}

		// Pin incrementers and decrementers to separate OS threads (when enough
		// Ps exist) with a 1-slot atomic ping-pong handoff (credit in {0, 1})
		// so Add(+1) and Add(-1) accumulate on distinct P stripes while true
		// live count stays in [0, pairs].
		var writerWG sync.WaitGroup
		for range pairs {
			var credit atomic.Int32
			writerWG.Go(func() {
				if pinThreads {
					runtime.LockOSThread()
					defer runtime.UnlockOSThread()
				}
				for range iters {
					for spins := 0; credit.Load() != 0; spins++ {
						if !pinThreads || spins&63 == 63 {
							runtime.Gosched()
						}
					}
					ctr.Add(1)
					credit.Store(1)
				}
			})
			writerWG.Go(func() {
				if pinThreads {
					runtime.LockOSThread()
					defer runtime.UnlockOSThread()
				}
				for range iters {
					for spins := 0; credit.Load() != 1; spins++ {
						if !pinThreads || spins&63 == 63 {
							runtime.Gosched()
						}
					}
					ctr.Add(-1)
					credit.Store(0)
				}
			})
		}
		writerWG.Wait()
		done.Store(true)
		readerWG.Wait()

		assert.Equal(t, int64(0), observedClampedNeg.Load(), "clamped Load() must never return negative")
		assert.Equal(t, int64(0), ctr.Load(), "quiescent Load() must return exact 0")
		assert.Equal(t, int64(0), ctr.rawValue(), "quiescent rawValue() must return exact 0")
		t.Logf(
			"mode=%s GOMAXPROCS=%d raw_negative_reads=%d clamped_negative_reads=%d quiescent=%d",
			tracesOnMemoryMode,
			runtime.GOMAXPROCS(0),
			observedRawNeg.Load(),
			observedClampedNeg.Load(),
			ctr.Load(),
		)
	})
}

func makeM5LightBatch(numTraces int) ptrace.Traces {
	traces := ptrace.NewTraces()
	rs := traces.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "bench-svc")
	ss := rs.ScopeSpans().AppendEmpty()
	spans := ss.Spans()
	start := time.Unix(1700000000, 0)
	for i := range numTraces {
		span := spans.AppendEmpty()
		span.SetTraceID(uInt64ToTraceID(uint64(i + 1)))
		span.SetSpanID(uInt64ToSpanID(uint64(i + 1)))
		span.SetName("GET /items")
		span.SetKind(ptrace.SpanKindServer)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
	}
	return traces
}

// BenchmarkSyncCounterShardedThroughput measures sharded tail-sampling
// throughput under production ticker cadence (1s) and BlockOnOverflow=false so
// steady-state traffic continuously triggers processTrace (+1) and FIFO
// eviction dropTrace (-1) on the shared tracesOnMemory counter.
func BenchmarkSyncCounterShardedThroughput(b *testing.B) {
	b.Run("DirectCounterPair", func(b *testing.B) {
		var ctr tracesOnMemoryCounter
		ctr.Add(1)
		ctr.Add(-1)
		m5IsolateTestingPB()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				ctr.Add(1)
				ctr.Add(-1)
			}
		})
	})

	const tracesPerBatch = 64
	template := makeM5LightBatch(tracesPerBatch)

	for _, numShards := range []uint32{1, 4, 12, 24} {
		b.Run(fmt.Sprintf("ShardedFIFO/shards=%d", numShards), func(b *testing.B) {
			cfg := Config{
				SamplingStrategy: samplingStrategyTraceComplete,
				DecisionWait:     30 * time.Second,
				NumTraces:        uint64(numShards) * 256,
				NumShards:        numShards,
				PolicyCfgs: []PolicyCfg{
					{sharedPolicyCfg: sharedPolicyCfg{Name: "always-sample", Type: AlwaysSample}},
				},
				BlockOnOverflow:             false,
				DropPendingTracesOnShutdown: true,
				Options: []Option{
					// Production 1s ticker cadence: tracesOnMemory is write-heavy
					// (+1 on insert, -1 on FIFO eviction), read only once/sec/shard.
					withTickerFrequency(time.Second),
				},
			}
			p, err := newTracesProcessor(b.Context(), processortest.NewNopSettings(metadata.Type), consumertest.NewNop(), cfg)
			require.NoError(b, err)
			require.NoError(b, p.Start(b.Context(), componenttest.NewNopHost()))
			defer func() {
				require.NoError(b, p.Shutdown(b.Context()))
			}()

			// Fill shards to capacity before timing so every steady-state trace
			// triggers both Add(+1) and FIFO dropTrace Add(-1).
			var iter atomic.Uint64
			for range int(numShards)*5 + 4 {
				batch := cloneWithNewTraceIDs(template, iter.Add(1))
				require.NoError(b, p.ConsumeTraces(b.Context(), batch))
			}

			m5IsolateTestingPB()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				localTemplate := makeM5LightBatch(tracesPerBatch)
				for pb.Next() {
					batch := cloneWithNewTraceIDs(localTemplate, iter.Add(1))
					_ = p.ConsumeTraces(b.Context(), batch)
				}
			})
			b.StopTimer()
		})
	}
}
