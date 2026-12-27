package storage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrFaultInjected = errors.New("storage: injected fault")

// FaultRule controls deterministic fault injection for a single storage operation class.
type FaultRule struct {
	FailNext int           // fail the next N calls (decremented atomically)
	Delay    time.Duration // optional injected latency
	Err      error         // custom error (defaults to ErrFaultInjected)
}

// FaultBackend wraps any storage.Backend to inject transient errors, network partitions,
// latency spikes, and to count exact RPC calls for performance & chaos verification.
type FaultBackend struct {
	Inner Backend

	mu          sync.Mutex
	partitioned bool
	rules       map[string]*FaultRule
	counts      map[string]*atomic.Uint64
}

func NewFaultBackend(inner Backend) *FaultBackend {
	return &FaultBackend{
		Inner:  inner,
		rules:  make(map[string]*FaultRule),
		counts: make(map[string]*atomic.Uint64),
	}
}

func (f *FaultBackend) SetPartitioned(p bool) {
	f.mu.Lock()
	f.partitioned = p
	f.mu.Unlock()
}

func (f *FaultBackend) Inject(op string, rule FaultRule) {
	f.mu.Lock()
	cp := rule
	f.rules[op] = &cp
	f.mu.Unlock()
}

func (f *FaultBackend) ClearAll() {
	f.mu.Lock()
	f.partitioned = false
	f.rules = make(map[string]*FaultRule)
	f.mu.Unlock()
}

func (f *FaultBackend) Count(op string) uint64 {
	f.mu.Lock()
	c := f.counts[op]
	f.mu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

func (f *FaultBackend) ResetCounts() {
	f.mu.Lock()
	f.counts = make(map[string]*atomic.Uint64)
	f.mu.Unlock()
}

func (f *FaultBackend) before(ctx context.Context, op string) error {
	f.mu.Lock()
	c := f.counts[op]
	if c == nil {
		c = &atomic.Uint64{}
		f.counts[op] = c
	}
	c.Add(1)
	part := f.partitioned
	var delay time.Duration
	var failErr error
	if r := f.rules[op]; r != nil {
		delay = r.Delay
		if r.FailNext > 0 {
			r.FailNext--
			if r.Err != nil {
				failErr = r.Err
			} else {
				failErr = ErrFaultInjected
			}
		}
	}
	f.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if part {
		return ErrFaultInjected
	}
	return failErr
}

func (f *FaultBackend) Group(route []byte) Group {
	return &faultGroup{fb: f, inner: f.Inner.Group(route)}
}

func (f *FaultBackend) KeepAlive(ctx context.Context, lease Lease) (Lease, error) {
	if err := f.before(ctx, "KeepAlive"); err != nil {
		return Lease{}, err
	}
	return f.Inner.KeepAlive(ctx, lease)
}

func (f *FaultBackend) RevokeLease(ctx context.Context, lease Lease) error {
	if err := f.before(ctx, "RevokeLease"); err != nil {
		return err
	}
	return f.Inner.RevokeLease(ctx, lease)
}

func (f *FaultBackend) CreateBlob(ctx context.Context, tier Tier, name, requestID string) (BlobWriter, error) {
	if err := f.before(ctx, "CreateBlob"); err != nil {
		return nil, err
	}
	w, err := f.Inner.CreateBlob(ctx, tier, name, requestID)
	if err != nil {
		return nil, err
	}
	return &faultBlobWriter{fb: f, inner: w}, nil
}

func (f *FaultBackend) FinalizeBlob(ctx context.Context, tier Tier, seqID uint64) (BlobSummary, error) {
	if err := f.before(ctx, "FinalizeBlob"); err != nil {
		return BlobSummary{}, err
	}
	return f.Inner.FinalizeBlob(ctx, tier, seqID)
}

func (f *FaultBackend) DeleteBlob(ctx context.Context, tier Tier, seqID uint64) error {
	if err := f.before(ctx, "DeleteBlob"); err != nil {
		return err
	}
	return f.Inner.DeleteBlob(ctx, tier, seqID)
}

func (f *FaultBackend) ListBlobChunks(ctx context.Context, tier Tier, seqID uint64) ([]ChunkMeta, error) {
	if err := f.before(ctx, "ListBlobChunks"); err != nil {
		return nil, err
	}
	return f.Inner.ListBlobChunks(ctx, tier, seqID)
}

func (f *FaultBackend) ReadChunk(ctx context.Context, tier Tier, chunkID []byte, offset, length uint64) ([]byte, error) {
	if err := f.before(ctx, "ReadChunk"); err != nil {
		return nil, err
	}
	return f.Inner.ReadChunk(ctx, tier, chunkID, offset, length)
}

func (f *FaultBackend) ReadBlob(ctx context.Context, tier Tier, seqID uint64) ([]byte, error) {
	if err := f.before(ctx, "ReadBlob"); err != nil {
		return nil, err
	}
	return f.Inner.ReadBlob(ctx, tier, seqID)
}

func (f *FaultBackend) ReadBlobRange(ctx context.Context, tier Tier, seqID uint64, offset, length uint64) ([]byte, error) {
	if err := f.before(ctx, "ReadBlobRange"); err != nil {
		return nil, err
	}
	return f.Inner.ReadBlobRange(ctx, tier, seqID, offset, length)
}

func (f *FaultBackend) PutImmutableBlob(ctx context.Context, tier Tier, name, requestID string, data []byte) (uint64, error) {
	if err := f.before(ctx, "PutImmutableBlob"); err != nil {
		return 0, err
	}
	return f.Inner.PutImmutableBlob(ctx, tier, name, requestID, data)
}

func (f *FaultBackend) HasColdTier() bool { return f.Inner.HasColdTier() }
func (f *FaultBackend) Close() error      { return f.Inner.Close() }

type faultGroup struct {
	fb    *FaultBackend
	inner Group
}

func (g *faultGroup) Route() []byte { return g.inner.Route() }

func (g *faultGroup) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := g.fb.before(ctx, "Get"); err != nil {
		return nil, false, err
	}
	return g.inner.Get(ctx, key)
}

func (g *faultGroup) Write(ctx context.Context, requestID string, mutations []Mutation) (uint64, error) {
	if err := g.fb.before(ctx, "Write"); err != nil {
		return 0, err
	}
	return g.inner.Write(ctx, requestID, mutations)
}

func (g *faultGroup) ConditionalWrite(ctx context.Context, requestID string, compares []Compare, mutations []Mutation, lease *Lease) (ConditionalResult, error) {
	if err := g.fb.before(ctx, "ConditionalWrite"); err != nil {
		return ConditionalResult{}, err
	}
	return g.inner.ConditionalWrite(ctx, requestID, compares, mutations, lease)
}

func (g *faultGroup) Scan(ctx context.Context, opts ScanOptions) ([]KVEntry, error) {
	if err := g.fb.before(ctx, "Scan"); err != nil {
		return nil, err
	}
	return g.inner.Scan(ctx, opts)
}

func (g *faultGroup) Watch(ctx context.Context, prefix []byte, fromRev uint64, limit uint32, wait time.Duration) (WatchResult, error) {
	if err := g.fb.before(ctx, "Watch"); err != nil {
		return WatchResult{}, err
	}
	return g.inner.Watch(ctx, prefix, fromRev, limit, wait)
}

func (g *faultGroup) GrantLease(ctx context.Context, session, requestID string, ttl time.Duration) (Lease, error) {
	if err := g.fb.before(ctx, "GrantLease"); err != nil {
		return Lease{}, err
	}
	return g.inner.GrantLease(ctx, session, requestID, ttl)
}

type faultBlobWriter struct {
	fb    *FaultBackend
	inner BlobWriter
}

func (w *faultBlobWriter) SeqID() uint64 { return w.inner.SeqID() }
func (w *faultBlobWriter) Tier() Tier    { return w.inner.Tier() }

func (w *faultBlobWriter) Append(ctx context.Context, data []byte) (uint64, error) {
	if err := w.fb.before(ctx, "Append"); err != nil {
		return 0, err
	}
	return w.inner.Append(ctx, data)
}

func (w *faultBlobWriter) Close(ctx context.Context) error {
	if err := w.fb.before(ctx, "BlobClose"); err != nil {
		return err
	}
	return w.inner.Close(ctx)
}

func (w *faultBlobWriter) Release(ctx context.Context) error {
	return w.inner.Release(ctx)
}
