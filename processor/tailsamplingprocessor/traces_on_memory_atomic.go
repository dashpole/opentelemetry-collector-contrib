// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !go1.28 || !tailsampling_synccounter

package tailsamplingprocessor

import "sync/atomic"

const tracesOnMemoryMode = "atomic"

type tracesOnMemoryCounter struct {
	v atomic.Int64
}

func (c *tracesOnMemoryCounter) Add(delta int64) {
	c.v.Add(delta)
}

func (c *tracesOnMemoryCounter) Load() int64 {
	return c.v.Load()
}

func (c *tracesOnMemoryCounter) rawValue() int64 {
	return c.v.Load()
}
