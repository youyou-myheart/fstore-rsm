package httpx

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMiddlewareAuthRateLimitTraceAndMetrics(t *testing.T) {
	mw := NewMiddleware(Config{
		Service:        "test_svc",
		AuthToken:      "secret-tok",
		RateLimitRPS:   1,
		RateLimitBurst: 2,
	})
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if TraceIDFromContext(r.Context()) == "" {
			t.Error("missing trace id in ctx")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	h := mw.Wrap(base)

	// 1. Healthz bypasses auth
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Trace-ID") == "" {
		t.Fatalf("healthz failed: code=%d trace=%q", rec.Code, rec.Header().Get("X-Trace-ID"))
	}

	// 2. Unauthorized without token
	req = httptest.NewRequest(http.MethodGet, "/v1/data", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// 3. Authorized + W3C traceparent + burst of 2 succeeds, 3rd rate-limited
	for i := 0; i < 3; i++ {
		req = httptest.NewRequest(http.MethodGet, "/v1/data", nil)
		req.Header.Set("Authorization", "Bearer secret-tok")
		req.Header.Set("X-Tenant-ID", "t1")
		req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if i < 2 && rec.Code != http.StatusOK {
			t.Fatalf("req %d expected 200, got %d", i, rec.Code)
		}
		if i == 0 && rec.Header().Get("X-Trace-ID") != "4bf92f3577b34da6a3ce929d0e0e4736" {
			t.Fatalf("traceparent not propagated: %q", rec.Header().Get("X-Trace-ID"))
		}
		if i == 2 && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("req 2 expected 429, got %d", rec.Code)
		}
	}

	var buf bytes.Buffer
	mw.WritePrometheusMetrics(&buf)
	out := buf.String()
	if !strings.Contains(out, "test_svc_http_requests_total 5") || !strings.Contains(out, "test_svc_http_request_duration_seconds_bucket") {
		t.Fatalf("unexpected metrics output:\n%s", out)
	}
}
