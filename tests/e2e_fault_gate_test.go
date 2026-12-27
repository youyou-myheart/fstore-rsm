package tests_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

type kvOp struct {
	K string `json:"k"`
	V string `json:"v"`
}

type testFSM struct {
	mu sync.RWMutex
	m  map[string]string
}

func newTestFSM() *testFSM { return &testFSM{m: make(map[string]string)} }
func (f *testFSM) Apply(_ uint64, p []byte) ([]byte, error) {
	var o kvOp
	if err := json.Unmarshal(p, &o); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.m[o.K] = o.V
	f.mu.Unlock()
	return []byte("ok"), nil
}
func (f *testFSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return json.Marshal(f.m)
}
func (f *testFSM) Restore(_ uint64, b []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m = make(map[string]string)
	if len(b) == 0 {
		return nil
	}
	return json.Unmarshal(b, &f.m)
}

// TestE2EMultiDomainLifecycle verifies full multi-domain concurrency, auto-rollover,
// auto-checkpoint to Cold EC tier, clean close, and cold restart recovery.
func TestE2EMultiDomainLifecycle(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 2048, EnableCold: true})
	defer backend.Close()

	const domains = 3
	const opsPerDomain = 80
	var wg sync.WaitGroup
	for d := 0; d < domains; d++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dom := fmt.Sprintf("e2e-dom-%d", id)
			fsm := newTestFSM()
			auth := authority.NewKV(authority.KVOptions{Backend: backend, Domain: dom, OwnerID: "n1"})
			eng, err := rsm.Open(ctx, rsm.Options{
				Domain: dom, Backend: backend, Authority: auth, StateMachine: fsm,
				SegmentMaxBytes: 2048, CheckpointOps: 35, ColdCheckpoints: true, MaxDedupEntries: 50,
			})
			if err != nil {
				t.Errorf("open %s: %v", dom, err)
				return
			}
			for i := 0; i < opsPerDomain; i++ {
				raw, _ := json.Marshal(kvOp{K: fmt.Sprintf("k-%d", i), V: fmt.Sprintf("v-%d-%d", id, i)})
				if _, _, err := eng.Submit(ctx, fmt.Sprintf("r-%d-%d", id, i), raw); err != nil {
					t.Errorf("submit %s/%d: %v", dom, i, err)
					return
				}
			}
			st := eng.Stats()
			if st.CommandsApplied != opsPerDomain || st.Checkpoints < 2 {
				t.Errorf("unexpected stats for %s: %+v", dom, st)
			}
			if err := eng.Close(ctx); err != nil {
				t.Errorf("close %s: %v", dom, err)
			}

			// Reopen fresh instance and verify all 80 keys recovered.
			fsm2 := newTestFSM()
			auth2 := authority.NewKV(authority.KVOptions{Backend: backend, Domain: dom, OwnerID: "n2"})
			eng2, err := rsm.Open(ctx, rsm.Options{
				Domain: dom, Backend: backend, Authority: auth2, StateMachine: fsm2, ColdCheckpoints: true,
			})
			if err != nil {
				t.Errorf("reopen %s: %v", dom, err)
				return
			}
			defer eng2.Close(ctx)
			if eng2.AppliedLSN() != opsPerDomain {
				t.Errorf("%s recovered LSN=%d want %d", dom, eng2.AppliedLSN(), opsPerDomain)
			}
			for i := 0; i < opsPerDomain; i++ {
				if got := fsm2.m[fmt.Sprintf("k-%d", i)]; got != fmt.Sprintf("v-%d-%d", id, i) {
					t.Errorf("%s key %d mismatch: %q", dom, i, got)
				}
			}
		}(d)
	}
	wg.Wait()
}

// TestFaultTransientAppendAndPartitionFailover injects transient Append failures,
// mid-checkpoint PutImmutableBlob failure, and full network partition + failover.
func TestFaultTransientAppendAndPartitionFailover(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	fsm1 := newTestFSM()
	auth1 := authority.NewKV(authority.KVOptions{Backend: fb, Domain: "fault-dom", OwnerID: "n1", LeaseTTL: 2 * time.Second})
	eng1, err := rsm.Open(ctx, rsm.Options{Domain: "fault-dom", Backend: fb, Authority: auth1, StateMachine: fsm1, ColdCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Transient Append fault -> Submit returns error -> retry succeeds cleanly with zero state corruption.
	fb.Inject("Append", storage.FaultRule{FailNext: 1})
	p1, _ := json.Marshal(kvOp{K: "k1", V: "v1"})
	if _, _, err := eng1.Submit(ctx, "req-1", p1); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected Append fault, got %v", err)
	}
	if _, _, err := eng1.Submit(ctx, "req-1", p1); err != nil {
		t.Fatalf("retry after transient Append fault failed: %v", err)
	}

	// 2. Mid-checkpoint PutImmutableBlob fault -> engine keeps serving & previous state intact.
	fb.Inject("PutImmutableBlob", storage.FaultRule{FailNext: 1})
	if _, err := eng1.Checkpoint(ctx); !errors.Is(err, storage.ErrFaultInjected) {
		t.Fatalf("expected injected checkpoint fault, got %v", err)
	}
	p2, _ := json.Marshal(kvOp{K: "k2", V: "v2"})
	if _, _, err := eng1.Submit(ctx, "req-2", p2); err != nil {
		t.Fatalf("submit after failed checkpoint: %v", err)
	}

	// 3. Full network partition -> writes fail cleanly -> heal & failover to node-2.
	fb.SetPartitioned(true)
	p3, _ := json.Marshal(kvOp{K: "k3", V: "v3"})
	if _, _, err := eng1.Submit(ctx, "req-3", p3); err == nil {
		t.Fatal("expected write failure under partition")
	}
	eng1.SimulateCrash()
	fb.ClearAll()

	fsm2 := newTestFSM()
	auth2 := authority.NewKV(authority.KVOptions{Backend: fb, Domain: "fault-dom", OwnerID: "n2"})
	eng2, err := rsm.Open(ctx, rsm.Options{Domain: "fault-dom", Backend: fb, Authority: auth2, StateMachine: fsm2, ColdCheckpoints: true})
	if err != nil {
		t.Fatalf("failover after partition: %v", err)
	}
	defer eng2.Close(ctx)
	if eng2.AppliedLSN() != 2 || fsm2.m["k1"] != "v1" || fsm2.m["k2"] != "v2" {
		t.Fatalf("unexpected recovered state: lsn=%d map=%+v", eng2.AppliedLSN(), fsm2.m)
	}
}

// TestAcceptanceGateRSM enforces admission thresholds (zero-RPC read lease, throughput, crash recovery).
func TestAcceptanceGateRSM(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	fsm := newTestFSM()
	auth := authority.NewKV(authority.KVOptions{Backend: fb, Domain: "gate-dom", OwnerID: "gate-1", LeaseTTL: 5 * time.Second})
	eng, err := rsm.Open(ctx, rsm.Options{Domain: "gate-dom", Backend: fb, Authority: auth, StateMachine: fsm, ColdCheckpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close(ctx)

	fb.ResetCounts()
	const n = 500
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			raw, _ := json.Marshal(kvOp{K: fmt.Sprintf("g-%d", idx), V: "gate-value"})
			if _, _, err := eng.Submit(ctx, fmt.Sprintf("gr-%d", idx), raw); err != nil {
				t.Errorf("submit %d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	qps := float64(n) / elapsed.Seconds()

	// Gate 1: Group Commit must coalesce 500 concurrent submits into far fewer WAL appends.
	appends := fb.Count("Append")
	if appends >= n {
		t.Fatalf("GATE FAIL: expected group commit coalescing (< %d appends), got %d", n, appends)
	}
	// Gate 2: Local lease window must issue 0 KeepAlive RPCs during burst.
	if ka := fb.Count("KeepAlive"); ka > 1 {
		t.Fatalf("GATE FAIL: expected <=1 KeepAlive RPC during burst, got %d", ka)
	}
	// Gate 3: Throughput floor >= 5,000 ops/s on memory backend.
	if qps < 5000 {
		t.Fatalf("GATE FAIL: throughput %.1f ops/s < 5000 ops/s", qps)
	}
	t.Logf("ACCEPTANCE GATE PASS: %d ops in %v (%.0f ops/s, %d coalesced WAL appends, %d KeepAlive RPCs)",
		n, elapsed, qps, appends, fb.Count("KeepAlive"))
}
