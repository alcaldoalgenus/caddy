package reverseproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ActiveHealthChecks defines the configuration for active health checking.
type ActiveHealthChecks struct {
	Path         string
	Port         int
	Interval     time.Duration
	Timeout      time.Duration
	MaxSize      int64
	Headers      http.Header
	ExpectStatus int
	ExpectBody   string

	// Unique key identifying this active health check configuration
	key    string
	idOnce sync.Once

	// Lifecycle management
	ctx        context.Context
	cancelFunc context.CancelFunc
	wg         sync.WaitGroup
	running    int32

	// Local isolated health state tracking: upstream dial -> isHealthy
	stateMu sync.RWMutex
	state   map[string]bool

	// Client used for health checks
	client *http.Client
}

// PassiveHealthChecks defines passive health checking configuration.
type PassiveHealthChecks struct {
	MaxFails        int
	FailDuration    time.Duration
	UnhealthyStatus []int
}

// HealthChecks groups active and passive health checks.
type HealthChecks struct {
	Active  *ActiveHealthChecks
	Passive *PassiveHealthChecks
}

// Key returns the deterministic unique key for this active health check configuration.
func (a *ActiveHealthChecks) Key() string {
	a.idOnce.Do(func() {
		if a.key == "" {
			h := sha256.New()
			h.Write([]byte(fmt.Sprintf("%s|%d|%v|%d|%s", a.Path, a.Port, a.Headers, a.ExpectStatus, a.ExpectBody)))
			a.key = hex.EncodeToString(h.Sum(nil))[:16]
		}
	})
	return a.key
}

// SetKey explicitly sets the key (useful for handler-specific scoping).
func (a *ActiveHealthChecks) SetKey(k string) {
	a.key = k
}

// IsHealthy returns the active health state of an upstream dial address.
func (a *ActiveHealthChecks) IsHealthy(dial string) bool {
	a.stateMu.RLock()
	defer a.stateMu.RUnlock()
	if a.state == nil {
		return true
	}
	healthy, exists := a.state[dial]
	if !exists {
		return true
	}
	return healthy
}

// SetHealthy sets the active health state for an upstream.
func (a *ActiveHealthChecks) SetHealthy(dial string, healthy bool) {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	if a.state == nil {
		a.state = make(map[string]bool)
	}
	a.state[dial] = healthy
}

// Start launches the active health check loop for the given upstreams.
func (a *ActiveHealthChecks) Start(upstreams UpstreamPool) {
	if !atomic.CompareAndSwapInt32(&a.running, 0, 1) {
		return // already running
	}

	if a.Interval <= 0 {
		a.Interval = 10 * time.Second
	}
	if a.Timeout <= 0 {
		a.Timeout = 3 * time.Second
	}
	if a.ExpectStatus <= 0 {
		a.ExpectStatus = http.StatusOK
	}

	a.client = &http.Client{
		Timeout: a.Timeout,
	}

	a.ctx, a.cancelFunc = context.WithCancel(context.Background())
	key := a.Key()

	// Initial immediate check
	for _, u := range upstreams {
		a.checkUpstream(u, key)
	}

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		ticker := time.NewTicker(a.Interval)
		defer ticker.Stop()

		for {
			select {
			case <-a.ctx.Done():
				return
			case <-ticker.C:
				for _, u := range upstreams {
					select {
					case <-a.ctx.Done():
						return
					default:
						a.checkUpstream(u, key)
					}
				}
			}
		}
	}()
}

// Stop gracefully stops the active health check loop.
func (a *ActiveHealthChecks) Stop() {
	if !atomic.CompareAndSwapInt32(&a.running, 1, 0) {
		return
	}
	if a.cancelFunc != nil {
		a.cancelFunc()
	}
	a.wg.Wait()
}

func (a *ActiveHealthChecks) checkUpstream(u *Upstream, key string) {
	host := u.Dial
	if a.Port > 0 {
		host = replacePort(u.Dial, a.Port)
	}

	url := fmt.Sprintf("http://%s%s", host, a.Path)
	req, err := http.NewRequestWithContext(a.ctx, http.MethodGet, url, nil)
	if err != nil {
		a.SetHealthy(u.Dial, false)
		u.SetActiveHealth(key, false)
		return
	}

	for k, vv := range a.Headers {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}

	resp, err := a.client.Do(req)
	if err != nil {
		a.SetHealthy(u.Dial, false)
		u.SetActiveHealth(key, false)
		return
	}
	defer resp.Body.Close()

	healthy := true
	if a.ExpectStatus > 0 && resp.StatusCode != a.ExpectStatus {
		healthy = false
	}

	if healthy && a.ExpectBody != "" {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
		if string(body) != a.ExpectBody {
			healthy = false
		}
	}

	a.SetHealthy(u.Dial, healthy)
	u.SetActiveHealth(key, healthy)
}

func replacePort(dial string, port int) string {
	host := dial
	for i := len(dial) - 1; i >= 0; i-- {
		if dial[i] == ':' {
			host = dial[:i]
			break
		}
	}
	return host + ":" + strconv.Itoa(port)
}
