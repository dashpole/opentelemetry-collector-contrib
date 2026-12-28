// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build go1.28 && spanmetrics_synccounter

package metrics

import "sync"

const (
	CounterMode           = "synccounter"
	concurrentMetricsMode = true
)

type metricUint64Counter struct {
	c sync.Counter[uint64]
}

func (c *metricUint64Counter) Add(delta uint64) {
	c.c.Add(delta)
}

func (c *metricUint64Counter) Load() uint64 {
	return c.c.Value()
}

type metricFloat64Counter struct {
	c sync.Counter[float64]
}

func (c *metricFloat64Counter) Add(delta float64) {
	c.c.Add(delta)
}

func (c *metricFloat64Counter) Load() float64 {
	return c.c.Value()
}
