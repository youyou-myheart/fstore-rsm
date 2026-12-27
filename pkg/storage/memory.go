package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type memLease struct {
	lease   Lease
	expires time.Time
	revoked bool
}

type memReceipt struct {
	digest [32]byte
	res    ConditionalResult
}

type memGroupState struct {
	kv       map[string][]byte
	rev      uint64
	events   []WatchEvent
	receipts map[string]memReceipt
	watchers []chan struct{}
}

type memChunk struct {
	id   []byte
	data []byte
}

type memBlob struct {
	seqID     uint64
	name      string
	tier      Tier
	chunks    []*memChunk
	closed    bool
	finalized bool
	deleted   bool
}

// MemoryBackend is an in-memory, race-safe implementation of Backend that mirrors
// FStore's route_key isolation, atomic CAS + request_id dedup, lease expiration,
// watch stream, append-only Blob/Chunk semantics, and Hot/Cold tiering.
type MemoryBackend struct {
	mu           sync.RWMutex
	groups       map[string]*memGroupState
	leases       map[uint64]*memLease
	leaseReq     map[string]Lease
	blobs        map[Tier]map[uint64]*memBlob
	blobNames    map[Tier]map[string]uint64
	chunks       map[Tier]map[string]*memChunk
	nextLeaseID  atomic.Uint64
	nextBlobSeq  atomic.Uint64
	chunkMaxSize int
	hasCold      bool
	closed       bool
}

type MemoryOptions struct {
	ChunkMaxSize int
	EnableCold   bool
}

func NewMemory(opts ...MemoryOptions) *MemoryBackend {
	o := MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true}
	if len(opts) > 0 {
		if opts[0].ChunkMaxSize > 0 {
			o.ChunkMaxSize = opts[0].ChunkMaxSize
		}
		o.EnableCold = opts[0].EnableCold
	}
	return &MemoryBackend{
		groups:       make(map[string]*memGroupState),
		leases:       make(map[uint64]*memLease),
		leaseReq:     make(map[string]Lease),
		blobs:        map[Tier]map[uint64]*memBlob{TierHot: {}, TierCold: {}},
		blobNames:    map[Tier]map[string]uint64{TierHot: {}, TierCold: {}},
		chunks:       map[Tier]map[string]*memChunk{TierHot: {}, TierCold: {}},
		chunkMaxSize: o.ChunkMaxSize,
		hasCold:      o.EnableCold,
	}
}

func (m *MemoryBackend) HasColdTier() bool { return m.hasCold }

func (m *MemoryBackend) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, g := range m.groups {
		for _, ch := range g.watchers {
			close(ch)
		}
		g.watchers = nil
	}
	return nil
}

func (m *MemoryBackend) Group(route []byte) Group {
	return &memGroup{b: m, route: append([]byte(nil), route...)}
}

func (m *MemoryBackend) groupStateLocked(route []byte) *memGroupState {
	rk := string(route)
	g := m.groups[rk]
	if g == nil {
		g = &memGroupState{
			kv:       make(map[string][]byte),
			receipts: make(map[string]memReceipt),
		}
		m.groups[rk] = g
	}
	return g
}

func (m *MemoryBackend) notifyGroupLocked(g *memGroupState) {
	for _, ch := range g.watchers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (m *MemoryBackend) checkLeaseLocked(l *Lease) error {
	if l == nil {
		return nil
	}
	ml, ok := m.leases[l.ID]
	if !ok || ml.revoked || ml.lease.Generation != l.Generation || ml.lease.Session != l.Session {
		return ErrLeaseExpired
	}
	if time.Now().After(ml.expires) {
		return ErrLeaseExpired
	}
	return nil
}

func (m *MemoryBackend) KeepAlive(_ context.Context, lease Lease) (Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return Lease{}, ErrClosed
	}
	ml, ok := m.leases[lease.ID]
	if !ok || ml.revoked || ml.lease.Generation != lease.Generation || ml.lease.Session != lease.Session {
		return Lease{}, ErrLeaseExpired
	}
	if time.Now().After(ml.expires) {
		return Lease{}, ErrLeaseExpired
	}
	ttl := ml.lease.Remaining
	if ttl <= 0 {
		ttl = 3 * time.Second
	}
	ml.expires = time.Now().Add(ttl)
	out := ml.lease
	out.Remaining = ttl
	return out, nil
}

func (m *MemoryBackend) RevokeLease(_ context.Context, lease Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if ml, ok := m.leases[lease.ID]; ok && ml.lease.Generation == lease.Generation {
		ml.revoked = true
	}
	return nil
}

type memGroup struct {
	b     *MemoryBackend
	route []byte
}

func (g *memGroup) Route() []byte { return append([]byte(nil), g.route...) }

func (g *memGroup) Get(_ context.Context, key []byte) ([]byte, bool, error) {
	g.b.mu.RLock()
	defer g.b.mu.RUnlock()
	if g.b.closed {
		return nil, false, ErrClosed
	}
	st := g.b.groups[string(g.route)]
	if st == nil {
		return nil, false, nil
	}
	v, ok := st.kv[string(key)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}

func hashOp(compares []Compare, mutations []Mutation) [32]byte {
	h := sha256.New()
	for _, c := range compares {
		h.Write(c.Key)
		if c.Exists != nil {
			if *c.Exists {
				h.Write([]byte{1})
			} else {
				h.Write([]byte{0})
			}
		}
		if c.CompareValue {
			h.Write([]byte{2})
			h.Write(c.Value)
		}
	}
	for _, mu := range mutations {
		h.Write(mu.Key)
		if mu.Delete {
			h.Write([]byte{9})
		} else {
			h.Write([]byte{8})
			h.Write(mu.Value)
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (g *memGroup) Write(_ context.Context, requestID string, mutations []Mutation) (uint64, error) {
	res, err := g.ConditionalWrite(context.Background(), requestID, nil, mutations, nil)
	return res.LSN, err
}

func (g *memGroup) ConditionalWrite(_ context.Context, requestID string, compares []Compare, mutations []Mutation, lease *Lease) (ConditionalResult, error) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.b.closed {
		return ConditionalResult{}, ErrClosed
	}
	st := g.b.groupStateLocked(g.route)
	digest := hashOp(compares, mutations)
	if requestID != "" {
		if prev, ok := st.receipts[requestID]; ok {
			if prev.digest != digest {
				return ConditionalResult{}, ErrConflict
			}
			return prev.res, nil
		}
	}
	if err := g.b.checkLeaseLocked(lease); err != nil {
		return ConditionalResult{}, err
	}
	for i, c := range compares {
		cur, exists := st.kv[string(c.Key)]
		if c.Exists != nil && exists != *c.Exists {
			res := ConditionalResult{Matched: false, FailedCompare: uint32(i), LSN: st.rev}
			if requestID != "" {
				st.receipts[requestID] = memReceipt{digest: digest, res: res}
			}
			return res, nil
		}
		if c.CompareValue {
			if !exists || !bytes.Equal(cur, c.Value) {
				res := ConditionalResult{Matched: false, FailedCompare: uint32(i), LSN: st.rev}
				if requestID != "" {
					st.receipts[requestID] = memReceipt{digest: digest, res: res}
				}
				return res, nil
			}
		}
	}
	st.rev++
	lsn := st.rev
	for _, mu := range mutations {
		k := string(mu.Key)
		if mu.Delete {
			delete(st.kv, k)
			st.events = append(st.events, WatchEvent{Key: append([]byte(nil), mu.Key...), Delete: true, Revision: lsn})
		} else {
			cp := append([]byte(nil), mu.Value...)
			st.kv[k] = cp
			st.events = append(st.events, WatchEvent{Key: append([]byte(nil), mu.Key...), Value: cp, Revision: lsn})
		}
	}
	res := ConditionalResult{Matched: true, LSN: lsn}
	if requestID != "" {
		st.receipts[requestID] = memReceipt{digest: digest, res: res}
	}
	g.b.notifyGroupLocked(st)
	return res, nil
}

func (g *memGroup) Scan(_ context.Context, opts ScanOptions) ([]KVEntry, error) {
	g.b.mu.RLock()
	defer g.b.mu.RUnlock()
	if g.b.closed {
		return nil, ErrClosed
	}
	st := g.b.groups[string(g.route)]
	if st == nil {
		return nil, nil
	}
	keys := make([]string, 0, len(st.kv))
	for k := range st.kv {
		kb := []byte(k)
		if len(opts.Prefix) > 0 && !bytes.HasPrefix(kb, opts.Prefix) {
			continue
		}
		if len(opts.Start) > 0 && bytes.Compare(kb, opts.Start) < 0 {
			continue
		}
		if len(opts.End) > 0 && bytes.Compare(kb, opts.End) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if opts.Reverse {
		for i, j := 0, len(keys)-1; i < j; i, j = i+1, j-1 {
			keys[i], keys[j] = keys[j], keys[i]
		}
	}
	if opts.Limit > 0 && len(keys) > int(opts.Limit) {
		keys = keys[:opts.Limit]
	}
	out := make([]KVEntry, 0, len(keys))
	for _, k := range keys {
		out = append(out, KVEntry{
			Key:      []byte(k),
			Value:    append([]byte(nil), st.kv[k]...),
			Revision: st.rev,
		})
	}
	return out, nil
}

func (g *memGroup) Watch(ctx context.Context, prefix []byte, fromRev uint64, limit uint32, wait time.Duration) (WatchResult, error) {
	if limit == 0 {
		limit = 256
	}
	deadline := time.Now().Add(wait)
	for {
		g.b.mu.Lock()
		if g.b.closed {
			g.b.mu.Unlock()
			return WatchResult{}, ErrClosed
		}
		st := g.b.groupStateLocked(g.route)
		startRev := fromRev
		if startRev == 0 {
			startRev = st.rev + 1
		}
		var evs []WatchEvent
		var lastRev uint64
		for _, ev := range st.events {
			if ev.Revision < startRev {
				continue
			}
			lastRev = ev.Revision
			if len(prefix) > 0 && !bytes.HasPrefix(ev.Key, prefix) {
				continue
			}
			evs = append(evs, WatchEvent{
				Key:      append([]byte(nil), ev.Key...),
				Value:    append([]byte(nil), ev.Value...),
				Delete:   ev.Delete,
				Revision: ev.Revision,
			})
			if uint32(len(evs)) >= limit {
				break
			}
		}
		if len(evs) > 0 || wait <= 0 || time.Now().After(deadline) {
			nextRev := startRev
			if lastRev >= nextRev {
				nextRev = lastRev + 1
			}
			g.b.mu.Unlock()
			return WatchResult{Events: evs, NextRevision: nextRev}, nil
		}
		ch := make(chan struct{}, 1)
		st.watchers = append(st.watchers, ch)
		g.b.mu.Unlock()

		rem := time.Until(deadline)
		if rem <= 0 {
			return WatchResult{NextRevision: startRev}, nil
		}
		timer := time.NewTimer(rem)
		select {
		case <-ctx.Done():
			timer.Stop()
			return WatchResult{}, ctx.Err()
		case <-ch:
			timer.Stop()
		case <-timer.C:
			return WatchResult{NextRevision: startRev}, nil
		}
	}
}

func (g *memGroup) GrantLease(_ context.Context, session, requestID string, ttl time.Duration) (Lease, error) {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	if g.b.closed {
		return Lease{}, ErrClosed
	}
	if ttl <= 0 {
		ttl = 3 * time.Second
	}
	if requestID != "" {
		if prev, ok := g.b.leaseReq[requestID]; ok {
			return prev, nil
		}
	}
	id := g.b.nextLeaseID.Add(1)
	l := Lease{
		ShardID:    1,
		ID:         id,
		Generation: 1,
		Session:    session,
		Remaining:  ttl,
	}
	g.b.leases[id] = &memLease{lease: l, expires: time.Now().Add(ttl)}
	if requestID != "" {
		g.b.leaseReq[requestID] = l
	}
	return l, nil
}

func (m *MemoryBackend) checkTier(tier Tier) (Tier, error) {
	if tier == "" {
		tier = TierHot
	}
	if tier == TierCold && !m.hasCold {
		return "", ErrNoColdPool
	}
	return tier, nil
}

type memBlobWriter struct {
	b        *MemoryBackend
	tier     Tier
	seqID    uint64
	released bool
	mu       sync.Mutex
}

func (m *MemoryBackend) CreateBlob(_ context.Context, tier Tier, name, _ string) (BlobWriter, error) {
	t, err := m.checkTier(tier)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrClosed
	}
	if existing, ok := m.blobNames[t][name]; ok {
		b := m.blobs[t][existing]
		if b.deleted {
			return nil, ErrConflict
		}
		return &memBlobWriter{b: m, tier: t, seqID: existing}, nil
	}
	seq := m.nextBlobSeq.Add(1)
	mb := &memBlob{seqID: seq, name: name, tier: t}
	m.blobs[t][seq] = mb
	m.blobNames[t][name] = seq
	return &memBlobWriter{b: m, tier: t, seqID: seq}, nil
}

func (w *memBlobWriter) SeqID() uint64 { return w.seqID }
func (w *memBlobWriter) Tier() Tier    { return w.tier }

func (w *memBlobWriter) Append(_ context.Context, data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.released {
		return 0, ErrClosed
	}
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	mb := w.b.blobs[w.tier][w.seqID]
	if mb == nil || mb.deleted {
		return 0, ErrNotFound
	}
	if mb.closed || mb.finalized {
		return 0, ErrConflict
	}
	if len(mb.chunks) == 0 || len(mb.chunks[len(mb.chunks)-1].data)+len(data) > w.b.chunkMaxSize {
		cid := makeChunkID(w.tier, w.seqID, len(mb.chunks))
		ch := &memChunk{id: cid}
		mb.chunks = append(mb.chunks, ch)
		w.b.chunks[w.tier][string(cid)] = ch
	}
	cur := mb.chunks[len(mb.chunks)-1]
	cur.data = append(cur.data, data...)
	var total uint64
	for _, ch := range mb.chunks {
		total += uint64(len(ch.data))
	}
	return total, nil
}

func makeChunkID(tier Tier, seq uint64, idx int) []byte {
	var space byte = 1
	if tier == TierCold {
		space = 2
	}
	raw := fmt.Sprintf("%05x%011x%02x%014x", 1, seq, space, idx)
	out, _ := hex.DecodeString(raw)
	if len(out) == 0 {
		return []byte(raw)
	}
	return []byte(raw)
}

func (w *memBlobWriter) Close(_ context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	if mb := w.b.blobs[w.tier][w.seqID]; mb != nil {
		mb.closed = true
	}
	return nil
}

func (w *memBlobWriter) Release(_ context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.released = true
	return nil
}

func (m *MemoryBackend) FinalizeBlob(_ context.Context, tier Tier, seqID uint64) (BlobSummary, error) {
	t, err := m.checkTier(tier)
	if err != nil {
		return BlobSummary{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mb := m.blobs[t][seqID]
	if mb == nil || mb.deleted {
		return BlobSummary{}, ErrNotFound
	}
	mb.closed = true
	mb.finalized = true
	var total uint64
	for _, ch := range mb.chunks {
		total += uint64(len(ch.data))
	}
	return BlobSummary{SeqID: seqID, LogicalLength: total, Finalized: true, Tier: t}, nil
}

func (m *MemoryBackend) DeleteBlob(_ context.Context, tier Tier, seqID uint64) error {
	t, err := m.checkTier(tier)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mb := m.blobs[t][seqID]
	if mb == nil {
		return ErrNotFound
	}
	mb.deleted = true
	for _, ch := range mb.chunks {
		delete(m.chunks[t], string(ch.id))
	}
	return nil
}

func (m *MemoryBackend) ListBlobChunks(_ context.Context, tier Tier, seqID uint64) ([]ChunkMeta, error) {
	t, err := m.checkTier(tier)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	mb := m.blobs[t][seqID]
	if mb == nil || mb.deleted {
		return nil, ErrNotFound
	}
	out := make([]ChunkMeta, 0, len(mb.chunks))
	for _, ch := range mb.chunks {
		out = append(out, ChunkMeta{
			ID:     append([]byte(nil), ch.id...),
			Length: uint64(len(ch.data)),
		})
	}
	return out, nil
}

func (m *MemoryBackend) ReadChunk(_ context.Context, tier Tier, chunkID []byte, offset, length uint64) ([]byte, error) {
	t, err := m.checkTier(tier)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	ch := m.chunks[t][string(chunkID)]
	if ch == nil {
		return nil, ErrNotFound
	}
	if offset >= uint64(len(ch.data)) {
		return []byte{}, nil
	}
	end := offset + length
	if end > uint64(len(ch.data)) {
		end = uint64(len(ch.data))
	}
	return append([]byte(nil), ch.data[offset:end]...), nil
}

func (m *MemoryBackend) ReadBlob(ctx context.Context, tier Tier, seqID uint64) ([]byte, error) {
	chunks, err := m.ListBlobChunks(ctx, tier, seqID)
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, c := range chunks {
		total += c.Length
	}
	return m.ReadBlobRange(ctx, tier, seqID, 0, total)
}

func (m *MemoryBackend) ReadBlobRange(ctx context.Context, tier Tier, seqID uint64, offset, length uint64) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	chunks, err := m.ListBlobChunks(ctx, tier, seqID)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, length)
	var pos uint64
	reqEnd := offset + length
	for _, ch := range chunks {
		cStart := pos
		cEnd := pos + ch.Length
		pos = cEnd
		if cEnd <= offset || cStart >= reqEnd {
			continue
		}
		rStart := uint64(0)
		if offset > cStart {
			rStart = offset - cStart
		}
		rEnd := ch.Length
		if reqEnd < cEnd {
			rEnd = reqEnd - cStart
		}
		part, err := m.ReadChunk(ctx, tier, ch.ID, rStart, rEnd-rStart)
		if err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

func (m *MemoryBackend) PutImmutableBlob(ctx context.Context, tier Tier, name, requestID string, data []byte) (uint64, error) {
	w, err := m.CreateBlob(ctx, tier, name, requestID)
	if err != nil {
		return 0, err
	}
	if len(data) > 0 {
		const maxAppend = 4 << 20
		for off := 0; off < len(data); off += maxAppend {
			end := off + maxAppend
			if end > len(data) {
				end = len(data)
			}
			if _, err := w.Append(ctx, data[off:end]); err != nil {
				_ = w.Release(ctx)
				return 0, err
			}
		}
	}
	if err := w.Close(ctx); err != nil {
		_ = w.Release(ctx)
		return 0, err
	}
	seqID := w.SeqID()
	if _, err := m.FinalizeBlob(ctx, tier, seqID); err != nil {
		return 0, err
	}
	return seqID, nil
}
