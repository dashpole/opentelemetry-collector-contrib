// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !spanmetrics_atomic && (!go1.28 || !spanmetrics_synccounter)

package metrics

const (
	CounterMode           = "mutex"
	concurrentMetricsMode = false
)

type metricUint64Counter struct {
	v uint64
}

func (c *metricUint64Counter) Add(delta uint64) {
	c.v += delta
}

func (c *metricUint64Counter) Load() uint64 {
	return c.v
}

type metricFloat64Counter struct {
	v float64
}

func (c *metricFloat64Counter) Add(delta float64) {
	c.v += delta
}

func (c *metricFloat64Counter) Load() float64 {
	return c.v
}
