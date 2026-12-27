//go:build fstore

package storage

import (
	"context"
	"fmt"
	"time"

	fsdk "github.com/youyou-myheart/FStore/bindings/go"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
)

type chunkCacheKey struct {
	tier  Tier
	seqID uint64
}

// FStoreOptions configures a real Linux FStore client connection (with optional Cold/EC pool).
type FStoreOptions struct {
	Master         string
	HotPool        string
	ColdPool       string // optional second FStore Pool backed by an RS EC Space
	ConnectTimeout time.Duration
	Timeout        time.Duration
	MaxPending     int
}

type FStoreBackend struct {
	hot        *fsdk.Client
	cold       *fsdk.Client
	chunkCache *lru.Cache[chunkCacheKey, []ChunkMeta]
}

func OpenFStore(o FStoreOptions) (*FStoreBackend, error) {
	if o.Master == "" || o.HotPool == "" {
		return nil, fmt.Errorf("fstore-rsm: Master and HotPool are required")
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 3 * time.Second
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
	if o.MaxPending <= 0 {
		o.MaxPending = 256
	}
	hot, err := fsdk.Open(fsdk.Options{
		Master:         o.Master,
		Pool:           o.HotPool,
		ConnectTimeout: o.ConnectTimeout,
		Timeout:        o.Timeout,
		MaxPending:     o.MaxPending,
	})
	if err != nil {
		return nil, err
	}
	var cold *fsdk.Client
	if o.ColdPool != "" && o.ColdPool != o.HotPool {
		cold, err = fsdk.Open(fsdk.Options{
			Master:         o.Master,
			Pool:           o.ColdPool,
			ConnectTimeout: o.ConnectTimeout,
			Timeout:        o.Timeout,
			MaxPending:     o.MaxPending,
		})
		if err != nil {
			_ = hot.Close()
			return nil, err
		}
	}
	return &FStoreBackend{
		hot:        hot,
		cold:       cold,
		chunkCache: lru.New[chunkCacheKey, []ChunkMeta](4096, 0),
	}, nil
}

func (b *FStoreBackend) clientFor(tier Tier) (*fsdk.Client, Tier, error) {
	if tier == "" || tier == TierHot {
		return b.hot, TierHot, nil
	}
	if tier == TierCold {
		if b.cold == nil {
			return nil, "", ErrNoColdPool
		}
		return b.cold, TierCold, nil
	}
	return nil, "", fmt.Errorf("fstore-rsm: unknown tier %q", tier)
}

func (b *FStoreBackend) HasColdTier() bool { return b.cold != nil }

func (b *FStoreBackend) Close() error {
	err1 := b.hot.Close()
	var err2 error
	if b.cold != nil {
		err2 = b.cold.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func (b *FStoreBackend) Group(route []byte) Group {
	return &fstoreGroup{g: b.hot.Group(route), route: append([]byte(nil), route...)}
}

func (b *FStoreBackend) KeepAlive(ctx context.Context, lease Lease) (Lease, error) {
	l, err := b.hot.KeepAlive(ctx, toSDKLease(lease))
	if err != nil {
		return Lease{}, err
	}
	return fromSDKLease(l), nil
}

func (b *FStoreBackend) RevokeLease(ctx context.Context, lease Lease) error {
	return b.hot.RevokeLease(ctx, toSDKLease(lease))
}

func toSDKLease(l Lease) fsdk.Lease {
	return fsdk.Lease{
		ShardID:    l.ShardID,
		ID:         l.ID,
		Generation: l.Generation,
		Session:    l.Session,
		Remaining:  l.Remaining,
	}
}

func fromSDKLease(l fsdk.Lease) Lease {
	return Lease{
		ShardID:    l.ShardID,
		ID:         l.ID,
		Generation: l.Generation,
		Session:    l.Session,
		Remaining:  l.Remaining,
	}
}

type fstoreGroup struct {
	g     *fsdk.Group
	route []byte
}

func (g *fstoreGroup) Route() []byte { return append([]byte(nil), g.route...) }

func (g *fstoreGroup) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	return g.g.Get(ctx, key)
}

func (g *fstoreGroup) Write(ctx context.Context, requestID string, mutations []Mutation) (uint64, error) {
	sm := make([]fsdk.Mutation, len(mutations))
	for i, m := range mutations {
		sm[i] = fsdk.Mutation{Key: m.Key, Value: m.Value, Delete: m.Delete}
	}
	return g.g.Write(ctx, requestID, sm)
}

func (g *fstoreGroup) ConditionalWrite(ctx context.Context, requestID string, compares []Compare, mutations []Mutation, lease *Lease) (ConditionalResult, error) {
	sc := make([]fsdk.Compare, len(compares))
	for i, c := range compares {
		sc[i] = fsdk.Compare{Key: c.Key, Exists: c.Exists, Value: c.Value, CompareValue: c.CompareValue}
	}
	sm := make([]fsdk.Mutation, len(mutations))
	for i, m := range mutations {
		sm[i] = fsdk.Mutation{Key: m.Key, Value: m.Value, Delete: m.Delete}
	}
	var sl *fsdk.Lease
	if lease != nil {
		tmp := toSDKLease(*lease)
		sl = &tmp
	}
	res, err := g.g.ConditionalWrite(ctx, requestID, sc, sm, sl)
	if err != nil {
		return ConditionalResult{}, err
	}
	return ConditionalResult{
		Matched:       res.Matched,
		FailedCompare: res.FailedCompare,
		LSN:           res.LSN,
	}, nil
}

func (g *fstoreGroup) Scan(ctx context.Context, opts ScanOptions) ([]KVEntry, error) {
	pageLimit := opts.Limit
	if pageLimit == 0 || pageLimit > 1024 {
		pageLimit = 1024
	}
	rows, err := g.g.ScanAll(ctx, fsdk.ScanOptions{
		Prefix:  opts.Prefix,
		Start:   opts.Start,
		End:     opts.End,
		Limit:   pageLimit,
		Reverse: opts.Reverse,
	})
	if err != nil {
		return nil, err
	}
	if opts.Limit > 0 && len(rows) > int(opts.Limit) {
		rows = rows[:opts.Limit]
	}
	out := make([]KVEntry, len(rows))
	for i, r := range rows {
		out[i] = KVEntry{Key: r.Key, Value: r.Value, Revision: r.Revision}
	}
	return out, nil
}

func (g *fstoreGroup) Watch(ctx context.Context, prefix []byte, fromRev uint64, limit uint32, wait time.Duration) (WatchResult, error) {
	waitMS := uint32(wait / time.Millisecond)
	if waitMS > 30000 {
		waitMS = 30000
	}
	res, err := g.g.Watch(ctx, prefix, fromRev, limit, waitMS)
	if err != nil {
		return WatchResult{}, err
	}
	evs := make([]WatchEvent, len(res.Entries))
	for i, e := range res.Entries {
		evs[i] = WatchEvent{
			Key:      e.Key,
			Value:    e.Value,
			Delete:   e.Flags != 0,
			Revision: e.Revision,
		}
	}
	return WatchResult{
		Events:       evs,
		NextRevision: res.NextAfter,
	}, nil
}

func (g *fstoreGroup) GrantLease(ctx context.Context, session, requestID string, ttl time.Duration) (Lease, error) {
	l, err := g.g.GrantLease(ctx, session, requestID, ttl)
	if err != nil {
		return Lease{}, err
	}
	return fromSDKLease(l), nil
}

type fstoreBlobWriter struct {
	w    *fsdk.BlobWriter
	tier Tier
}

func (w *fstoreBlobWriter) SeqID() uint64                                    { return w.w.SeqID() }
func (w *fstoreBlobWriter) Tier() Tier                                       { return w.tier }
func (w *fstoreBlobWriter) Append(ctx context.Context, d []byte) (uint64, error) { return w.w.Append(ctx, d) }
func (w *fstoreBlobWriter) Close(ctx context.Context) error                  { return w.w.Close(ctx) }
func (w *fstoreBlobWriter) Release(ctx context.Context) error                { return w.w.Release(ctx) }

func (b *FStoreBackend) CreateBlob(ctx context.Context, tier Tier, name, requestID string) (BlobWriter, error) {
	c, t, err := b.clientFor(tier)
	if err != nil {
		return nil, err
	}
	w, err := c.CreateBlob(ctx, name, requestID)
	if err != nil {
		return nil, err
	}
	return &fstoreBlobWriter{w: w, tier: t}, nil
}

func (b *FStoreBackend) FinalizeBlob(ctx context.Context, tier Tier, seqID uint64) (BlobSummary, error) {
	c, t, err := b.clientFor(tier)
	if err != nil {
		return BlobSummary{}, err
	}
	res, err := c.FinalizeBlob(ctx, seqID)
	if err != nil {
		return BlobSummary{}, err
	}
	b.chunkCache.Delete(chunkCacheKey{tier: t, seqID: seqID})
	return BlobSummary{
		SeqID:         seqID,
		LogicalLength: res.Length,
		Finalized:     res.Finalized,
		Tier:          t,
	}, nil
}

func (b *FStoreBackend) DeleteBlob(ctx context.Context, tier Tier, seqID uint64) error {
	c, t, err := b.clientFor(tier)
	if err != nil {
		return err
	}
	b.chunkCache.Delete(chunkCacheKey{tier: t, seqID: seqID})
	_, err = c.DeleteBlob(ctx, seqID)
	return err
}

func (b *FStoreBackend) ListBlobChunks(ctx context.Context, tier Tier, seqID uint64) ([]ChunkMeta, error) {
	c, t, err := b.clientFor(tier)
	if err != nil {
		return nil, err
	}
	ck := chunkCacheKey{tier: t, seqID: seqID}
	if cached, ok := b.chunkCache.Get(ck); ok {
		return cached, nil
	}
	rows, err := c.ListBlobChunks(ctx, seqID)
	if err != nil {
		return nil, err
	}
	out := make([]ChunkMeta, len(rows))
	for i, r := range rows {
		out[i] = ChunkMeta{ID: r.Key, Length: r.Length}
	}
	if len(out) > 0 {
		b.chunkCache.Put(ck, out, int64(len(out)*48))
	}
	return out, nil
}

func (b *FStoreBackend) ReadChunk(ctx context.Context, tier Tier, chunkID []byte, offset, length uint64) ([]byte, error) {
	c, _, err := b.clientFor(tier)
	if err != nil {
		return nil, err
	}
	return c.ReadChunk(ctx, chunkID, offset, length)
}

func (b *FStoreBackend) ReadBlob(ctx context.Context, tier Tier, seqID uint64) ([]byte, error) {
	chunks, err := b.ListBlobChunks(ctx, tier, seqID)
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, ch := range chunks {
		total += ch.Length
	}
	return b.ReadBlobRange(ctx, tier, seqID, 0, total)
}

func (b *FStoreBackend) ReadBlobRange(ctx context.Context, tier Tier, seqID uint64, offset, length uint64) ([]byte, error) {
	if length == 0 {
		return []byte{}, nil
	}
	chunks, err := b.ListBlobChunks(ctx, tier, seqID)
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
		// FStore single ReadChunk limit is 8 MiB; slice safely at 4 MiB.
		const maxRead = 4 << 20
		for cur := rStart; cur < rEnd; cur += maxRead {
			n := rEnd - cur
			if n > maxRead {
				n = maxRead
			}
			part, err := b.ReadChunk(ctx, tier, ch.ID, cur, n)
			if err != nil {
				return nil, err
			}
			out = append(out, part...)
		}
	}
	return out, nil
}

func (b *FStoreBackend) PutImmutableBlob(ctx context.Context, tier Tier, name, requestID string, data []byte) (uint64, error) {
	w, err := b.CreateBlob(ctx, tier, name, requestID)
	if err != nil {
		return 0, err
	}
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
	if err := w.Close(ctx); err != nil {
		_ = w.Release(ctx)
		return 0, err
	}
	seqID := w.SeqID()
	if _, err := b.FinalizeBlob(ctx, tier, seqID); err != nil {
		return 0, err
	}
	return seqID, nil
}
