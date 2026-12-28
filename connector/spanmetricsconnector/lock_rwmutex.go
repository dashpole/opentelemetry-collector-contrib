// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build spanmetrics_atomic || (go1.28 && spanmetrics_synccounter)

package spanmetricsconnector

import "sync"

const concurrentConnectorMode = true

type connectorLock struct {
	mu sync.RWMutex
}

func (l *connectorLock) Lock()    { l.mu.Lock() }
func (l *connectorLock) Unlock()  { l.mu.Unlock() }
func (l *connectorLock) RLock()   { l.mu.RLock() }
func (l *connectorLock) RUnlock() { l.mu.RUnlock() }
