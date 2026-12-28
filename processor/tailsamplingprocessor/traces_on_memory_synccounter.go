// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build go1.28 && tailsampling_synccounter

package tailsamplingprocessor

import "sync"

const tracesOnMemoryMode = "synccounter"

type tracesOnMemoryCounter struct {
	c sync.Counter[int64]
}

func (c *tracesOnMemoryCounter) Add(delta int64) {
	c.c.Add(delta)
}

func (c *tracesOnMemoryCounter) Load() int64 {
	return max(0, c.c.Value())
}

func (c *tracesOnMemoryCounter) rawValue() int64 {
	return c.c.Value()
}
