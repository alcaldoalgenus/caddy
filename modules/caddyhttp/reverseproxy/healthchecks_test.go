package reverseproxy

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestIsolatedActiveHealthChecks(t *testing.T) {
	// Spin up a single mock upstream server with two endpoints: /healthy (200 OK) and /failing (500)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthy":
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("healthy"))
		case "/failing":
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("error"))
		default:
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("ok"))
		}
	}))
	defer ts.Close()

	upstreamDial := ts.Listener.Addr().String()
	upstream1 := NewUpstream(upstreamDial)
	upstream2 := NewUpstream(upstreamDial)

	// Route A with active health check path /healthy
	handlerA := NewHandler("route-a", UpstreamPool{upstream1}, &HealthChecks{
		Active: &ActiveHealthChecks{
			Path:     "/healthy",
			Interval: 20 * time.Millisecond,
			Timeout:  1 * time.Second,
		},
	})
	defer handlerA.Close()

	// Route B with active health check path /failing
	handlerB := NewHandler("route-b", UpstreamPool{upstream2}, &HealthChecks{
		Active: &ActiveHealthChecks{
			Path:     "/failing",
			Interval: 20 * time.Millisecond,
			Timeout:  1 * time.Second,
		},
	})
	defer handlerB.Close()

	// Wait for health checks to execute multiple cycles
	time.Sleep(100 * time.Millisecond)

	// Handler A should see the upstream as healthy
	if !handlerA.IsAvailable(upstream1) {
		t.Fatalf("expected upstream1 to be healthy for handlerA")
	}
	selectedA, err := handlerA.Select()
	if err != nil || selectedA != upstream1 {
		t.Fatalf("expected handlerA to select upstream1, got %v, err: %v", selectedA, err)
	}

	// Handler B should see the upstream as unhealthy
	if handlerB.IsAvailable(upstream2) {
		t.Fatalf("expected upstream2 to be unhealthy for handlerB")
	}
	selectedB, err := handlerB.Select()
	if err != ErrNoAvailableUpstreams {
		t.Fatalf("expected handlerB to fail selection with ErrNoAvailableUpstreams, got %v, err: %v", selectedB, err)
	}

	// Verify over multiple check intervals that state does not flap
	for i := 0; i < 5; i++ {
		time.Sleep(25 * time.Millisecond)
		if !handlerA.IsAvailable(upstream1) {
		t.Fatalf("state flapped: handlerA upstream became unhealthy at iteration %d", i)
		}
		if handlerB.IsAvailable(upstream2) {
		t.Fatalf("state flapped: handlerB upstream became healthy at iteration %d", i)
		}
	}
}

func TestConcurrentRequestsUnderActiveHealthChecking(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health-ok":
			w.WriteHeader(http.StatusOK)
		case "/health-bad":
			w.WriteHeader(http.StatusInternalServerError)
		case "/proxy":
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("proxied response"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	upstreamDial := ts.Listener.Addr().String()
	sharedUpstream := NewUpstream(upstreamDial)

	handlerA := NewHandler("route-healthy", UpstreamPool{sharedUpstream}, &HealthChecks{
		Active: &ActiveHealthChecks{
			Path:     "/health-ok",
			Interval: 10 * time.Millisecond,
			Timeout:  500 * time.Millisecond,
		},
	})
	defer handlerA.Close()

	handlerB := NewHandler("route-failing", UpstreamPool{sharedUpstream}, &HealthChecks{
		Active: &ActiveHealthChecks{
			Path:     "/health-bad",
			Interval: 10 * time.Millisecond,
			Timeout:  500 * time.Millisecond,
		},
	})
	defer handlerB.Close()

	// Wait for initial health checks
	time.Sleep(30 * time.Millisecond)

	var wg sync.WaitGroup
	numRequests := 50
	droppedCount := int32(0)

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "http://example.com/proxy", nil)
			rec := httptest.NewRecorder()
		handlerA.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				droppedCount++
			}
		}()
	}

	wg.Wait()

	if droppedCount > 0 {
		t.Fatalf("expected 0 dropped requests on healthy route, got %d dropped", droppedCount)
	}

	// Also verify handlerB fails requests because its health check is failing
	reqB := httptest.NewRequest(http.MethodGet, "http://example.com/proxy", nil)
	recB := httptest.NewRecorder()
	handlerB.ServeHTTP(recB, reqB)
	if recB.Code != http.StatusBadGateway {
		t.Fatalf("expected handlerB to return 502 Bad Gateway, got %d", recB.Code)
	}
}

func TestDynamicReloadCleanup(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	upstream := NewUpstream(ts.Listener.Addr().String())
	handler := NewHandler("route-reload", UpstreamPool{upstream}, &HealthChecks{
		Active: &ActiveHealthChecks{
			Path:     "/",
			Interval: 10 * time.Millisecond,
			Timeout:  500 * time.Millisecond,
		},
	})

	time.Sleep(30 * time.Millisecond)
	if !handler.IsAvailable(upstream) {
		t.Fatalf("expected upstream to be healthy")
	}

	// Simulate reload teardown
	err := handler.Close()
	if err != nil {
		t.Fatalf("handler close failed: %v", err)
	}

	// Verify stopping twice is a no-op and doesn't panic
	handler.Close()
}
