package storage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound       = errors.New("fstore-rsm: not found")
	ErrConflict       = errors.New("fstore-rsm: conflict")
	ErrClosed         = errors.New("fstore-rsm: closed")
	ErrLeaseExpired   = errors.New("fstore-rsm: lease expired")
	ErrFStoreDisabled = errors.New("fstore-rsm: built without -tags=fstore")
	ErrNoColdPool     = errors.New("fstore-rsm: cold/EC pool not configured")
)

// Tier identifies whether a Blob resides in the hot multi-replica pool or cold RS EC pool.
type Tier string

const (
	TierHot  Tier = "hot"
	TierCold Tier = "cold"
)

// Mutation represents a single KV put or delete inside an atomic batch.
type Mutation struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// Compare represents a single precondition inside ConditionalWrite.
type Compare struct {
	Key          []byte
	Exists       *bool
	Value        []byte
	CompareValue bool
}

// KVEntry is one row returned by Scan.
type KVEntry struct {
	Key      []byte
	Value    []byte
	Revision uint64
}

// ScanOptions controls ordered range scanning inside a route group.
type ScanOptions struct {
	Prefix  []byte
	Start   []byte
	End     []byte
	Limit   uint32
	Reverse bool
}

// WatchEvent represents one committed mutation observed via Watch.
type WatchEvent struct {
	Key      []byte
	Value    []byte
	Delete   bool
	Revision uint64
}

// WatchResult holds a page of watch events and the next inclusive revision.
type WatchResult struct {
	Events       []WatchEvent
	NextRevision uint64
	Compacted    bool
}

// Lease represents an active FMeta coordination lease.
type Lease struct {
	ShardID    uint32
	ID         uint64
	Generation uint64
	Session    string
	Remaining  time.Duration
}

// ConditionalResult is returned by ConditionalWrite.
type ConditionalResult struct {
	Matched       bool
	FailedCompare uint32
	LSN           uint64
}

// ChunkMeta describes one physical Chunk belonging to an FStore Blob.
type ChunkMeta struct {
	ID     []byte
	Length uint64
}

// BlobSummary holds finalized metadata for a sealed Blob.
type BlobSummary struct {
	SeqID         uint64
	LogicalLength uint64
	Finalized     bool
	Tier          Tier
}

// BlobWriter appends sequential records to a single FStore Blob.
type BlobWriter interface {
	SeqID() uint64
	Tier() Tier
	Append(ctx context.Context, data []byte) (uint64, error)
	Close(ctx context.Context) error
	Release(ctx context.Context) error
}

// Group provides single-shard route_key-scoped KV and coordination operations.
type Group interface {
	Route() []byte
	Get(ctx context.Context, key []byte) ([]byte, bool, error)
	Write(ctx context.Context, requestID string, mutations []Mutation) (uint64, error)
	ConditionalWrite(ctx context.Context, requestID string, compares []Compare, mutations []Mutation, lease *Lease) (ConditionalResult, error)
	Scan(ctx context.Context, opts ScanOptions) ([]KVEntry, error)
	Watch(ctx context.Context, prefix []byte, fromRev uint64, limit uint32, wait time.Duration) (WatchResult, error)
	GrantLease(ctx context.Context, session, requestID string, ttl time.Duration) (Lease, error)
}

// Backend unifies FStore FMeta KV/Coordination and FServer Hot/Cold Blob storage.
type Backend interface {
	Group(route []byte) Group
	KeepAlive(ctx context.Context, lease Lease) (Lease, error)
	RevokeLease(ctx context.Context, lease Lease) error

	// Blob operations default to TierHot unless explicitly targeting a Tier.
	CreateBlob(ctx context.Context, tier Tier, name, requestID string) (BlobWriter, error)
	FinalizeBlob(ctx context.Context, tier Tier, seqID uint64) (BlobSummary, error)
	DeleteBlob(ctx context.Context, tier Tier, seqID uint64) error
	ListBlobChunks(ctx context.Context, tier Tier, seqID uint64) ([]ChunkMeta, error)
	ReadChunk(ctx context.Context, tier Tier, chunkID []byte, offset, length uint64) ([]byte, error)
	ReadBlob(ctx context.Context, tier Tier, seqID uint64) ([]byte, error)
	ReadBlobRange(ctx context.Context, tier Tier, seqID uint64, offset, length uint64) ([]byte, error)
	PutImmutableBlob(ctx context.Context, tier Tier, name, requestID string, data []byte) (uint64, error)
	HasColdTier() bool
	Close() error
}

// Helper pointers for Compare.Exists.
func BoolPtr(v bool) *bool { return &v }
