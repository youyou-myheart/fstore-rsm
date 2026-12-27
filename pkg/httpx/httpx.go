package httpx

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type traceCtxKey struct{}

// TraceIDFromContext extracts the W3C / X-Trace-ID attached by Middleware.
func TraceIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(traceCtxKey{}).(string); ok {
		return v
	}
	return ""
}

// Config controls authentication, rate-limiting, tracing, and Prometheus histograms.
type Config struct {
	Service        string
	AuthToken      string  // optional Bearer / X-API-Key token (empty = disabled)
	RateLimitRPS   float64 // optional per-tenant requests/sec (<=0 = disabled)
	RateLimitBurst float64 // token bucket burst (defaults to max(10, RateLimitRPS))
	SkipAuthPaths  []string
}

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0}

type bucketCounter struct {
	counts []atomic.Uint64 // len(defaultBuckets)+1 (+Inf)
	sumUS  atomic.Uint64
	total  atomic.Uint64
	errors atomic.Uint64
}

func newBucketCounter() *bucketCounter {
	return &bucketCounter{counts: make([]atomic.Uint64, len(defaultBuckets)+1)}
}

func (b *bucketCounter) observe(d time.Duration, isErr bool) {
	sec := d.Seconds()
	b.total.Add(1)
	b.sumUS.Add(uint64(d.Microseconds()))
	if isErr {
		b.errors.Add(1)
	}
	for i, bound := range defaultBuckets {
		if sec <= bound {
			b.counts[i].Add(1)
		}
	}
	b.counts[len(defaultBuckets)].Add(1)
}

type tokenBucket struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func (tb *tokenBucket) allow(rps, burst float64) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	if tb.last.IsZero() {
		tb.tokens = burst
		tb.last = now
	} else {
		elapsed := now.Sub(tb.last).Seconds()
		tb.tokens += elapsed * rps
		if tb.tokens > burst {
			tb.tokens = burst
		}
		tb.last = now
	}
	if tb.tokens < 1.0 {
		return false
	}
	tb.tokens -= 1.0
	return true
}

// Middleware wraps an http.Handler with W3C Trace-ID propagation, optional Bearer auth,
// per-tenant token-bucket rate limiting, and Prometheus HTTP latency histograms.
type Middleware struct {
	cfg      Config
	skipAuth map[string]bool
	hist     *bucketCounter

	limMu   sync.Mutex
	buckets map[string]*tokenBucket
}

func NewMiddleware(cfg Config) *Middleware {
	if cfg.Service == "" {
		cfg.Service = "fstore_service"
	}
	if cfg.RateLimitRPS > 0 && cfg.RateLimitBurst <= 0 {
		cfg.RateLimitBurst = cfg.RateLimitRPS
		if cfg.RateLimitBurst < 10 {
			cfg.RateLimitBurst = 10
		}
	}
	skip := map[string]bool{"/healthz": true, "/readyz": true, "/metrics": true}
	for _, p := range cfg.SkipAuthPaths {
		skip[p] = true
	}
	return &Middleware{
		cfg:      cfg,
		skipAuth: skip,
		hist:     newBucketCounter(),
		buckets:  make(map[string]*tokenBucket),
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func generateTraceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (m *Middleware) allowTenant(tenant string) bool {
	if m.cfg.RateLimitRPS <= 0 {
		return true
	}
	m.limMu.Lock()
	tb := m.buckets[tenant]
	if tb == nil {
		if len(m.buckets) > 4096 {
			clear(m.buckets)
		}
		tb = &tokenBucket{}
		m.buckets[tenant] = tb
	}
	m.limMu.Unlock()
	return tb.allow(m.cfg.RateLimitRPS, m.cfg.RateLimitBurst)
}

func (m *Middleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// 1. W3C traceparent / X-Trace-ID propagation.
		traceID := r.Header.Get("X-Trace-ID")
		if traceID == "" {
			if tp := r.Header.Get("traceparent"); tp != "" {
				parts := strings.Split(tp, "-")
				if len(parts) >= 2 && len(parts[1]) >= 16 {
					traceID = parts[1]
				}
			}
		}
		if traceID == "" {
			traceID = generateTraceID()
		}
		w.Header().Set("X-Trace-ID", traceID)
		r = r.WithContext(context.WithValue(r.Context(), traceCtxKey{}, traceID))

		// 2. Optional Bearer / X-API-Key authentication.
		if m.cfg.AuthToken != "" && !m.skipAuth[r.URL.Path] {
			tok := ""
			if ah := r.Header.Get("Authorization"); strings.HasPrefix(ah, "Bearer ") {
				tok = strings.TrimPrefix(ah, "Bearer ")
			} else if ak := r.Header.Get("X-API-Key"); ak != "" {
				tok = ak
			}
			if subtle.ConstantTimeCompare([]byte(tok), []byte(m.cfg.AuthToken)) != 1 {
				m.hist.observe(time.Since(start), true)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}

		// 3. Optional per-tenant / per-IP token bucket rate limiting.
		if m.cfg.RateLimitRPS > 0 && !m.skipAuth[r.URL.Path] {
			tenant := r.Header.Get("X-Tenant-ID")
			if tenant == "" {
				host, _, err := net.SplitHostPort(r.RemoteAddr)
				if err == nil {
					tenant = host
				} else {
					tenant = r.RemoteAddr
				}
			}
			if !m.allowTenant(tenant) {
				m.hist.observe(time.Since(start), true)
				w.Header().Set("Retry-After", "1")
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		m.hist.observe(time.Since(start), rec.status >= 400)
	})
}

// WritePrometheusMetrics outputs Prometheus-formatted HTTP latency histograms & totals.
func (m *Middleware) WritePrometheusMetrics(w io.Writer) {
	svc := m.cfg.Service
	fmt.Fprintf(w, "# TYPE %s_http_requests_total counter\n", svc)
	fmt.Fprintf(w, "%s_http_requests_total %d\n", svc, m.hist.total.Load())
	fmt.Fprintf(w, "%s_http_errors_total %d\n", svc, m.hist.errors.Load())
	fmt.Fprintf(w, "# TYPE %s_http_request_duration_seconds histogram\n", svc)
	for i, bound := range defaultBuckets {
		fmt.Fprintf(w, "%s_http_request_duration_seconds_bucket{le=\"%g\"} %d\n", svc, bound, m.hist.counts[i].Load())
	}
	fmt.Fprintf(w, "%s_http_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", svc, m.hist.counts[len(defaultBuckets)].Load())
	fmt.Fprintf(w, "%s_http_request_duration_seconds_sum %.6f\n", svc, float64(m.hist.sumUS.Load())/1e6)
	fmt.Fprintf(w, "%s_http_request_duration_seconds_count %d\n", svc, m.hist.total.Load())
}

// ListenAndServe serves HTTP or HTTPS (when certFile and keyFile are non-empty)
// with graceful shutdown tied to ctx.
func ListenAndServe(ctx context.Context, addr string, handler http.Handler, certFile, keyFile string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	var err error
	if certFile != "" && keyFile != "" {
		err = srv.ListenAndServeTLS(certFile, keyFile)
	} else {
		err = srv.ListenAndServe()
	}
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
