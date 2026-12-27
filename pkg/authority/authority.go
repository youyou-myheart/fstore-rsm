package authority

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

var (
	ErrNotLeader = errors.New("authority: not leader")
	ErrStaleTerm = errors.New("authority: stale fencing term")
)

// BlobRef identifies a physical FStore Blob pending asynchronous GC deletion.
type BlobRef struct {
	Tier  string `json:"tier"`
	SeqID uint64 `json:"seq_id"`
}

// RootRecord is the durable root pointer describing the active writer and head WAL Blob
// for a single RSM domain (e.g., an FStream partition or FTSDB shard).
type RootRecord struct {
	Domain         string    `json:"domain"`
	OwnerID        string    `json:"owner_id"`
	Address        string    `json:"address"`
	Term           uint64    `json:"term"`
	HeadBlobID     uint64    `json:"head_blob_id"`
	SnapshotBlob   uint64    `json:"snapshot_blob_id,omitempty"`
	SnapshotTier   string    `json:"snapshot_tier,omitempty"`
	SnapshotLSN    uint64    `json:"snapshot_lsn,omitempty"`
	PendingDeletes []BlobRef `json:"pending_deletes,omitempty"`
	UpdatedMS      int64     `json:"updated_ms"`
}

// Status reports current leadership & read-lease health.
type Status struct {
	Leader   bool
	Readable bool
	Term     uint64
	OwnerID  string
	Address  string
}

// Authority manages leader election, fencing terms, read leases, and root-blob publication.
type Authority interface {
	Campaign(ctx context.Context) (uint64, error)
	StepDown(ctx context.Context) error
	Status(ctx context.Context) Status
	VerifyLease(ctx context.Context, expectedTerm uint64) error
	CurrentRoot(ctx context.Context, domain string) (RootRecord, bool, error)
	PublishRoot(ctx context.Context, rec RootRecord) error
	Close() error
}

// KVAuthority implements Authority on top of FStore FMeta route_key CAS + Lease + KeepAlive.
// It works identically against MemoryBackend and real FStore FMeta.
type KVAuthority struct {
	backend   storage.Backend
	group     storage.Group
	domain    string
	ownerID   string
	address   string
	leaseTTL  time.Duration
	onLost    func()
	reqSeq    atomic.Uint64

	mu           sync.RWMutex
	leader       bool
	term         uint64
	lease        *storage.Lease
	leaseUntilNS atomic.Int64 // local monotonic-safe lease deadline (unix ns) with safety margin
	rawRoot      []byte
	stopCh       chan struct{}
	closed       bool
}

type KVOptions struct {
	Backend          storage.Backend
	Route            string
	Domain           string
	OwnerID          string
	Address          string
	LeaseTTL         time.Duration
	OnLeadershipLost func()
}

func NewKV(o KVOptions) *KVAuthority {
	if o.Route == "" {
		o.Route = "rsm-auth-" + o.Domain
	}
	if o.LeaseTTL <= 0 {
		o.LeaseTTL = 3 * time.Second
	}
	return &KVAuthority{
		backend:  o.Backend,
		group:    o.Backend.Group([]byte(o.Route)),
		domain:   o.Domain,
		ownerID:  o.OwnerID,
		address:  o.Address,
		leaseTTL: o.LeaseTTL,
		onLost:   o.OnLeadershipLost,
	}
}

func (a *KVAuthority) rootKey(domain string) []byte {
	return []byte("rsm/root/" + domain)
}

func (a *KVAuthority) nextReqID(op string) string {
	return fmt.Sprintf("rsm-auth-%s-%s-%d-%d", a.ownerID, op, time.Now().UnixNano(), a.reqSeq.Add(1))
}

func (a *KVAuthority) CurrentRoot(ctx context.Context, domain string) (RootRecord, bool, error) {
	if domain == "" {
		domain = a.domain
	}
	raw, ok, err := a.group.Get(ctx, a.rootKey(domain))
	if err != nil || !ok {
		return RootRecord{}, ok, err
	}
	var rec RootRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return RootRecord{}, false, err
	}
	return rec, true, nil
}

func (a *KVAuthority) Campaign(ctx context.Context) (uint64, error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return 0, storage.ErrClosed
	}
	if a.stopCh != nil {
		close(a.stopCh)
		a.stopCh = nil
	}
	a.mu.Unlock()

	lease, err := a.group.GrantLease(ctx, a.ownerID, a.nextReqID("lease"), a.leaseTTL)
	if err != nil {
		return 0, err
	}

	key := a.rootKey(a.domain)
	for attempt := 0; attempt < 5; attempt++ {
		raw, exists, err := a.group.Get(ctx, key)
		if err != nil {
			_ = a.backend.RevokeLease(ctx, lease)
			return 0, err
		}
		var rec RootRecord
		var cmp storage.Compare
		cmp.Key = key
		if !exists {
			cmp.Exists = storage.BoolPtr(false)
			rec = RootRecord{Domain: a.domain, Term: 1}
		} else {
			if err := json.Unmarshal(raw, &rec); err != nil {
				_ = a.backend.RevokeLease(ctx, lease)
				return 0, err
			}
			cmp.Exists = storage.BoolPtr(true)
			cmp.Value = raw
			cmp.CompareValue = true
			rec.Term++
		}
		rec.OwnerID = a.ownerID
		rec.Address = a.address
		rec.UpdatedMS = time.Now().UnixMilli()
		nextRaw, err := json.Marshal(rec)
		if err != nil {
			_ = a.backend.RevokeLease(ctx, lease)
			return 0, err
		}
		res, err := a.group.ConditionalWrite(ctx, a.nextReqID("campaign"),
			[]storage.Compare{cmp},
			[]storage.Mutation{{Key: key, Value: nextRaw}},
			&lease,
		)
		if err != nil {
			_ = a.backend.RevokeLease(ctx, lease)
			return 0, err
		}
		if !res.Matched {
			continue
		}
		a.mu.Lock()
		a.leader = true
		a.term = rec.Term
		lcopy := lease
		a.lease = &lcopy
		a.rawRoot = nextRaw
		a.refreshLocalLeaseWindow(a.leaseTTL)
		stop := make(chan struct{})
		a.stopCh = stop
		a.mu.Unlock()

		go a.keepAliveLoop(stop, lcopy)
		return rec.Term, nil
	}
	_ = a.backend.RevokeLease(ctx, lease)
	return 0, storage.ErrConflict
}

func (a *KVAuthority) refreshLocalLeaseWindow(ttl time.Duration) {
	// Keep a 25% safety margin before lease expiry (mirrors FStore FHA read-lease model).
	safe := ttl * 3 / 4
	if safe < 50*time.Millisecond {
		safe = 50 * time.Millisecond
	}
	a.leaseUntilNS.Store(time.Now().Add(safe).UnixNano())
}

func (a *KVAuthority) keepAliveLoop(stop <-chan struct{}, l storage.Lease) {
	interval := a.leaseTTL / 3
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cur := l
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			sentAt := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), interval)
			updated, err := a.backend.KeepAlive(ctx, cur)
			cancel()
			if err != nil {
				a.leaseUntilNS.Store(0)
				lost := false
				a.mu.Lock()
				if a.lease != nil && a.lease.ID == cur.ID {
					if a.leader {
						lost = true
					}
					a.leader = false
				}
				a.mu.Unlock()
				if lost && a.onLost != nil {
					go a.onLost()
				}
				return
			}
			cur = updated
			a.mu.Lock()
			if a.lease != nil && a.lease.ID == cur.ID {
				cp := cur
				a.lease = &cp
				safe := a.leaseTTL * 3 / 4
				if safe < 50*time.Millisecond {
					safe = 50 * time.Millisecond
				}
				a.leaseUntilNS.Store(sentAt.Add(safe).UnixNano())
			}
			a.mu.Unlock()
		}
	}
}

func (a *KVAuthority) StepDown(ctx context.Context) error {
	a.leaseUntilNS.Store(0)
	a.mu.Lock()
	a.leader = false
	if a.stopCh != nil {
		close(a.stopCh)
		a.stopCh = nil
	}
	l := a.lease
	a.lease = nil
	a.mu.Unlock()
	if l != nil {
		return a.backend.RevokeLease(ctx, *l)
	}
	return nil
}

func (a *KVAuthority) Status(_ context.Context) Status {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return Status{
		Leader:   a.leader,
		Readable: a.leader && a.lease != nil && time.Now().UnixNano() < a.leaseUntilNS.Load(),
		Term:     a.term,
		OwnerID:  a.ownerID,
		Address:  a.address,
	}
}

func (a *KVAuthority) VerifyLease(ctx context.Context, expectedTerm uint64) error {
	a.mu.RLock()
	leader := a.leader
	term := a.term
	l := a.lease
	a.mu.RUnlock()
	if !leader || l == nil {
		return ErrNotLeader
	}
	if expectedTerm != 0 && term != expectedTerm {
		return ErrStaleTerm
	}
	// Fast path: within locally confirmed lease safety window -> 0 network RPCs!
	if time.Now().UnixNano() < a.leaseUntilNS.Load() {
		return nil
	}
	sentAt := time.Now()
	if _, err := a.backend.KeepAlive(ctx, *l); err != nil {
		a.leaseUntilNS.Store(0)
		a.mu.Lock()
		a.leader = false
		a.mu.Unlock()
		return ErrNotLeader
	}
	safe := a.leaseTTL * 3 / 4
	if safe < 50*time.Millisecond {
		safe = 50 * time.Millisecond
	}
	a.leaseUntilNS.Store(sentAt.Add(safe).UnixNano())
	return nil
}

func (a *KVAuthority) PublishRoot(ctx context.Context, rec RootRecord) error {
	a.mu.RLock()
	leader := a.leader
	term := a.term
	l := a.lease
	prevRaw := append([]byte(nil), a.rawRoot...)
	a.mu.RUnlock()
	if !leader || l == nil {
		return ErrNotLeader
	}
	if rec.Term == 0 {
		rec.Term = term
	}
	if rec.Term != term {
		return ErrStaleTerm
	}
	if rec.Domain == "" {
		rec.Domain = a.domain
	}
	rec.OwnerID = a.ownerID
	rec.Address = a.address
	rec.UpdatedMS = time.Now().UnixMilli()

	nextRaw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	key := a.rootKey(rec.Domain)
	cmp := storage.Compare{Key: key}
	if len(prevRaw) > 0 {
		cmp.Exists = storage.BoolPtr(true)
		cmp.Value = prevRaw
		cmp.CompareValue = true
	} else {
		cmp.Exists = storage.BoolPtr(false)
	}
	res, err := a.group.ConditionalWrite(ctx, a.nextReqID("pub"),
		[]storage.Compare{cmp},
		[]storage.Mutation{{Key: key, Value: nextRaw}},
		l,
	)
	if err != nil {
		return err
	}
	if !res.Matched {
		a.mu.Lock()
		a.leader = false
		a.mu.Unlock()
		return ErrStaleTerm
	}
	a.mu.Lock()
	a.rawRoot = nextRaw
	a.mu.Unlock()
	return nil
}

func (a *KVAuthority) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	a.mu.Unlock()
	return a.StepDown(context.Background())
}
