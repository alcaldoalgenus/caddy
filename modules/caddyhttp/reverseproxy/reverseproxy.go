package reverseproxy

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

var (
	// ErrNoAvailableUpstreams is returned when no upstreams are healthy.
	ErrNoAvailableUpstreams = errors.New("no available upstreams")
)

// Handler represents a reverse proxy handler.
type Handler struct {
	ID           string
	Upstreams    UpstreamPool
	HealthChecks *HealthChecks
	Transport    http.RoundTripper

	// nextUpstreamIndex for round-robin load balancing
	rrIndex uint64
}

// NewHandler initializes a new reverse proxy handler.
func NewHandler(id string, upstreams UpstreamPool, healthChecks *HealthChecks) *Handler {
	h := &Handler{
		ID:           id,
		Upstreams:    upstreams,
		HealthChecks: healthChecks,
		Transport:    http.DefaultTransport,
	}
	if h.HealthChecks != nil && h.HealthChecks.Active != nil {
		if h.HealthChecks.Active.key == "" {
			h.HealthChecks.Active.SetKey(fmt.Sprintf("%s_%s", id, h.HealthChecks.Active.Key()))
		}
		h.HealthChecks.Active.Start(h.Upstreams)
	}
	return h
}

// Close cleans up resources associated with the handler.
func (h *Handler) Close() error {
	if h.HealthChecks != nil && h.HealthChecks.Active != nil {
		h.HealthChecks.Active.Stop()
	}
	return nil
}

// ActiveHealthKey returns the key used for active health check state scoping.
func (h *Handler) ActiveHealthKey() string {
	if h.HealthChecks != nil && h.HealthChecks.Active != nil {
		return h.HealthChecks.Active.Key()
	}
	return ""
}

// IsAvailable checks if the upstream is healthy and available within the scope of this handler.
func (h *Handler) IsAvailable(u *Upstream) bool {
	key := h.ActiveHealthKey()
	return u.Available(key)
}

// Select picks an available upstream from the pool using round-robin.
func (h *Handler) Select() (*Upstream, error) {
	if len(h.Upstreams) == 0 {
		return nil, ErrNoAvailableUpstreams
	}

	key := h.ActiveHealthKey()
	start := atomic.AddUint64(&h.rrIndex, 1) - 1
	n := uint64(len(h.Upstreams))

	for i := uint64(0); i < n; i++ {
		candidate := h.Upstreams[(start+i)%n]
		if candidate.Available(key) {
			return candidate, nil
		}
	}

	return nil, ErrNoAvailableUpstreams
}

// ServeHTTP handles proxying the request to an available upstream.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	upstream, err := h.Select()
	if err != nil {
		http.Error(w, "Bad Gateway: "+err.Error(), http.StatusBadGateway)
		return
	}

	atomic.AddInt64(&upstream.activeRequests, 1)
	defer atomic.AddInt64(&upstream.activeRequests, -1)

	outReq := r.Clone(r.Context())
	outReq.URL.Scheme = "http"
	outReq.URL.Host = upstream.Dial
	outReq.RequestURI = ""

	transport := h.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}

	resp, err := transport.RoundTrip(outReq)
	if err != nil {
		if h.HealthChecks != nil && h.HealthChecks.Passive != nil {
			upstream.RecordPassiveFail(h.HealthChecks.Passive.MaxFails, h.HealthChecks.Passive.FailDuration)
		}
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if h.HealthChecks != nil && h.HealthChecks.Passive != nil {
		for _, status := range h.HealthChecks.Passive.UnhealthyStatus {
			if resp.StatusCode == status {
				upstream.RecordPassiveFail(h.HealthChecks.Passive.MaxFails, h.HealthChecks.Passive.FailDuration)
				break
			}
		}
	}

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
