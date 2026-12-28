// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build spanmetrics_atomic && !spanmetrics_synccounter

package metrics

import (
	"math"
	"sync/atomic"
)

const (
	CounterMode           = "atomic"
	concurrentMetricsMode = true
)

type metricUint64Counter struct {
	v atomic.Uint64
}

func (c *metricUint64Counter) Add(delta uint64) {
	c.v.Add(delta)
}

func (c *metricUint64Counter) Load() uint64 {
	return c.v.Load()
}

type metricFloat64Counter struct {
	bits atomic.Uint64
}

func (c *metricFloat64Counter) Add(delta float64) {
	for {
		oldBits := c.bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)
		if c.bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (c *metricFloat64Counter) Load() float64 {
	return math.Float64frombits(c.bits.Load())
}
