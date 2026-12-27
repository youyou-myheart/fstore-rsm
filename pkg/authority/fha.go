//go:build fstore && fha

package authority

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/youyou-myheart/FStore/bindings/go/fha"
)

// FHAOptions configures an FStore native 5-voter Paxos FHA authority.
type FHAOptions struct {
	Master                 string
	ShardID                uint32
	Provision              bool
	Bootstrap              bool
	Group                  string
	NodeID                 string
	Address                string
	Voters                 [5]string
	AutoElection           bool
	AutoCheckpointInterval time.Duration // optional periodic FHA Paxos log compaction
	RPCTimeout             time.Duration
	Pool                   *fha.WorkerPool
	OnLeadershipLost       func()
}

type fhaDirFSM struct {
	mu    sync.RWMutex
	roots map[string]RootRecord
}

func newFHADirFSM() *fhaDirFSM {
	return &fhaDirFSM{roots: make(map[string]RootRecord)}
}

func (f *fhaDirFSM) Apply(_ uint64, cmd []byte) error {
	var rec RootRecord
	if err := json.Unmarshal(cmd, &rec); err != nil {
		return err
	}
	f.mu.Lock()
	f.roots[rec.Domain] = rec
	f.mu.Unlock()
	return nil
}

func (f *fhaDirFSM) Snapshot(_ uint64) ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	keys := make([]string, 0, len(f.roots))
	for k := range f.roots {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ordered := make([]RootRecord, 0, len(keys))
	for _, k := range keys {
		ordered = append(ordered, f.roots[k])
	}
	return json.Marshal(ordered)
}

func (f *fhaDirFSM) Restore(_ uint64, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.roots = make(map[string]RootRecord)
	if len(data) == 0 {
		return nil
	}
	var ordered []RootRecord
	if err := json.Unmarshal(data, &ordered); err != nil {
		return err
	}
	for _, rec := range ordered {
		f.roots[rec.Domain] = rec
	}
	return nil
}

// FHAAuthority runs a native FStore 5-replica Paxos group for leader election,
// 500ms read leases, and replicated RootRecord publication.
type FHAAuthority struct {
	group   *fha.Group
	fsm     *fhaDirFSM
	nodeID  string
	address string
	onLost  func()
	stopCh  chan struct{}
	wg      sync.WaitGroup

	mu   sync.RWMutex
	term fha.Term
}

func NewFHA(ctx context.Context, o FHAOptions) (*FHAAuthority, error) {
	fsm := newFHADirFSM()
	g, err := fha.Open(fha.Options{
		Master:       o.Master,
		ShardID:      o.ShardID,
		Provision:    o.Provision,
		Group:        o.Group,
		NodeID:       o.NodeID,
		Voters:       o.Voters,
		RPCTimeout:   o.RPCTimeout,
		AutoElection: o.AutoElection,
		Pool:         o.Pool,
	}, fsm)
	if err != nil {
		return nil, err
	}
	if o.Bootstrap {
		if err := g.Bootstrap(ctx); err != nil {
			_ = g.Close()
			return nil, fmt.Errorf("fha bootstrap: %w", err)
		}
	}
	a := &FHAAuthority{
		group:   g,
		fsm:     fsm,
		nodeID:  o.NodeID,
		address: o.Address,
		onLost:  o.OnLeadershipLost,
		stopCh:  make(chan struct{}),
	}
	if o.AutoCheckpointInterval > 0 {
		a.wg.Add(1)
		go func(interval time.Duration) {
			defer a.wg.Done()
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-a.stopCh:
					return
				case <-t.C:
					cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = a.group.Checkpoint(cctx)
					cancel()
				}
			}
		}(o.AutoCheckpointInterval)
	}
	return a, nil
}

func packFHATerm(t fha.Term) uint64 {
	return (t.ConfigEpoch << 32) | (t.Slot & 0xffffffff)
}

func (a *FHAAuthority) Campaign(ctx context.Context) (uint64, error) {
	if err := a.group.Campaign(ctx); err != nil {
		return 0, err
	}
	st, err := a.group.Status(ctx)
	if err != nil {
		return 0, err
	}
	t := fha.Term{ConfigEpoch: st.ConfigEpoch, Slot: st.Slot}
	a.mu.Lock()
	a.term = t
	a.mu.Unlock()
	return packFHATerm(t), nil
}

func (a *FHAAuthority) StepDown(ctx context.Context) error {
	return a.group.StepDown(ctx)
}

func (a *FHAAuthority) Status(ctx context.Context) Status {
	st, err := a.group.Status(ctx)
	if err != nil {
		return Status{OwnerID: a.nodeID, Address: a.address}
	}
	return Status{
		Leader:   st.Leader,
		Readable: st.Readable,
		Term:     packFHATerm(fha.Term{ConfigEpoch: st.ConfigEpoch, Slot: st.Slot}),
		OwnerID:  a.nodeID,
		Address:  a.address,
	}
}

func (a *FHAAuthority) VerifyLease(ctx context.Context, expectedTerm uint64) error {
	t, err := a.group.ReadTerm(ctx)
	if err != nil {
		return ErrNotLeader
	}
	if expectedTerm != 0 && packFHATerm(t) != expectedTerm {
		return ErrStaleTerm
	}
	return nil
}

func (a *FHAAuthority) CurrentRoot(ctx context.Context, domain string) (RootRecord, bool, error) {
	if _, err := a.group.ReadTerm(ctx); err == nil {
		var rec RootRecord
		var ok bool
		_, err := a.group.Read(ctx, func() ([]byte, error) {
			a.fsm.mu.RLock()
			rec, ok = a.fsm.roots[domain]
			a.fsm.mu.RUnlock()
			return nil, nil
		})
		if err == nil {
			return rec, ok, nil
		}
	}
	// Follower fallback: catch up and inspect local FSM hint.
	_ = a.group.CatchUp(ctx)
	a.fsm.mu.RLock()
	rec, ok := a.fsm.roots[domain]
	a.fsm.mu.RUnlock()
	return rec, ok, nil
}

func (a *FHAAuthority) PublishRoot(ctx context.Context, rec RootRecord) error {
	var t fha.Term
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		t, err = a.group.ReadTerm(ctx)
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		return ErrNotLeader
	}
	rec.OwnerID = a.nodeID
	rec.Address = a.address
	rec.Term = packFHATerm(t)
	rec.UpdatedMS = time.Now().UnixMilli()
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	select {
	case res := <-a.group.ProposeInTermAsync(ctx, t, raw):
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *FHAAuthority) Checkpoint(ctx context.Context) error {
	return a.group.Checkpoint(ctx)
}

func (a *FHAAuthority) Close() error {
	select {
	case <-a.stopCh:
	default:
		close(a.stopCh)
	}
	a.wg.Wait()
	return a.group.Close()
}
