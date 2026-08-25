package reverseproxy

import (
	"sync"
	"sync/atomic"
	"time"
)

// Upstream represents a backend host for proxying.
type Upstream struct {
	Dial        string
	MaxRequests int

	// Active health check state per checker key
	activeHealthMu sync.RWMutex
	activeHealth   map[string]bool

	// Passive health check state
	passiveMu      sync.RWMutex
	fails          int
	unhealthyUntil time.Time

	// Concurrency tracking
	activeRequests int64
}

// NewUpstream creates a new Upstream with initialized maps.
func NewUpstream(dial string) *Upstream {
	return &Upstream{
		Dial:         dial,
		activeHealth: make(map[string]bool),
	}
}

// SetActiveHealth updates active health state for a given checker key.
func (u *Upstream) SetActiveHealth(key string, healthy bool) {
	u.activeHealthMu.Lock()
	defer u.activeHealthMu.Unlock()
	if u.activeHealth == nil {
		u.activeHealth = make(map[string]bool)
	}
	u.activeHealth[key] = healthy
}

// GetActiveHealth retrieves active health state for a given checker key.
// If key is not found, defaults to true (healthy until proven otherwise).
func (u *Upstream) GetActiveHealth(key string) bool {
	u.activeHealthMu.RLock()
	defer u.activeHealthMu.RUnlock()
	if u.activeHealth == nil {
		return true
	}
	healthy, exists := u.activeHealth[key]
	if !exists {
		return true
	}
	return healthy
}

// SetPassiveUnhealthy marks the upstream unhealthy until a certain time.
func (u *Upstream) SetPassiveUnhealthy(until time.Time) {
	u.passiveMu.Lock()
	defer u.passiveMu.Unlock()
	u.unhealthyUntil = until
}

// RecordPassiveFail increments fail count and checks against max fails.
func (u *Upstream) RecordPassiveFail(maxFails int, failDuration time.Duration) {
	u.passiveMu.Lock()
	defer u.passiveMu.Unlock()
	u.fails++
	if maxFails > 0 && u.fails >= maxFails {
		u.unhealthyUntil = time.Now().Add(failDuration)
		u.fails = 0
	}
}

// IsPassiveHealthy returns whether the upstream is considered passively healthy.
func (u *Upstream) IsPassiveHealthy() bool {
	u.passiveMu.RLock()
	defer u.passiveMu.RUnlock()
	if !u.unhealthyUntil.IsZero() && time.Now().Before(u.unhealthyUntil) {
		return false
	}
	return true
}

// Available checks if upstream is available under the given active health check key.
func (u *Upstream) Available(key string) bool {
	if !u.IsPassiveHealthy() {
		return false
	}
	if key != "" && !u.GetActiveHealth(key) {
		return false
	}
	if u.MaxRequests > 0 && atomic.LoadInt64(&u.activeRequests) >= int64(u.MaxRequests) {
		return false
	}
	return true
}

// UpstreamPool is a slice of Upstream pointers.
type UpstreamPool []*Upstream
