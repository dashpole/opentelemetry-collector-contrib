// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !spanmetrics_atomic && (!go1.28 || !spanmetrics_synccounter)

package spanmetricsconnector

import "sync"

const concurrentConnectorMode = false

type connectorLock struct {
	mu sync.Mutex
}

func (l *connectorLock) Lock()    { l.mu.Lock() }
func (l *connectorLock) Unlock()  { l.mu.Unlock() }
func (l *connectorLock) RLock()   { l.mu.Lock() }
func (l *connectorLock) RUnlock() { l.mu.Unlock() }
