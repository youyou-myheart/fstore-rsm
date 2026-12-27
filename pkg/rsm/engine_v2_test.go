package rsm_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

type v2KvCmd struct {
	K string `json:"k"`
	V string `json:"v"`
}

type simpleKVSM struct {
	mu   sync.RWMutex
	data map[string]string
}

func newSimpleKVSM() *simpleKVSM { return &simpleKVSM{data: make(map[string]string)} }

func (s *simpleKVSM) Apply(_ uint64, payload []byte) ([]byte, error) {
	var c v2KvCmd
	if err := json.Unmarshal(payload, &c); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.data[c.K] = c.V
	s.mu.Unlock()
	return []byte("ok:" + c.K + "=" + c.V), nil
}

func (s *simpleKVSM) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(s.data)
}

func (s *simpleKVSM) Restore(_ uint64, snap []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]string)
	if len(snap) == 0 {
		return nil
	}
	return json.Unmarshal(snap, &s.data)
}

func (s *simpleKVSM) get(k string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.data[k]
}

// slowPutBackend delays PutImmutableBlob to verify Checkpoint does NOT stall concurrent Submits.
type slowPutBackend struct {
	storage.Backend
	delay time.Duration
}

func (b *slowPutBackend) PutImmutableBlob(ctx context.Context, tier storage.Tier, name, reqID string, data []byte) (uint64, error) {
	time.Sleep(b.delay)
	return b.Backend.PutImmutableBlob(ctx, tier, name, reqID, data)
}

func TestDurableDedupAcrossCheckpointAndRestart(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	auth1 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "dedup-dom", OwnerID: "n1", Address: "127.0.0.1:1"})
	sm1 := newSimpleKVSM()
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain:          "dedup-dom",
		Backend:         mem,
		Authority:       auth1,
		StateMachine:    sm1,
		ColdCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	raw, _ := json.Marshal(v2KvCmd{K: "alpha", V: "v1"})
	lsn1, rep1, err := eng1.Submit(ctx, "req-persist-1", raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng1.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	_ = eng1.Close(ctx)

	// Restart into a brand-new engine; WAL was truncated by Checkpoint so only Snapshot Envelope has req-persist-1!
	auth2 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "dedup-dom", OwnerID: "n2", Address: "127.0.0.1:2"})
	sm2 := newSimpleKVSM()
	eng2, err := rsm.Open(ctx, rsm.Options{
		Domain:       "dedup-dom",
		Backend:      mem,
		Authority:    auth2,
		StateMachine: sm2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close(ctx)

	// Re-submitting same requestID with different payload must return original LSN & reply without mutating state!
	raw2, _ := json.Marshal(v2KvCmd{K: "alpha", V: "MUTATED"})
	lsn2, rep2, err := eng2.Submit(ctx, "req-persist-1", raw2)
	if err != nil {
		t.Fatal(err)
	}
	if lsn2 != lsn1 || string(rep2) != string(rep1) {
		t.Fatalf("durable dedup mismatch: got (%d,%q) want (%d,%q)", lsn2, string(rep2), lsn1, string(rep1))
	}
	if got := sm2.get("alpha"); got != "v1" {
		t.Fatalf("state mutated despite durable dedup: %q", got)
	}
}

func TestNonBlockingAsyncCheckpointWithConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()
	slow := &slowPutBackend{Backend: mem, delay: 80 * time.Millisecond}

	auth1 := authority.NewKV(authority.KVOptions{Backend: slow, Domain: "async-ckpt", OwnerID: "n1", Address: "127.0.0.1:1"})
	sm1 := newSimpleKVSM()
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain:          "async-ckpt",
		Backend:         slow,
		Authority:       auth1,
		StateMachine:    sm1,
		ColdCheckpoints: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pre-checkpoint write
	p0, _ := json.Marshal(v2KvCmd{K: "k0", V: "before"})
	if _, _, err := eng1.Submit(ctx, "r0", p0); err != nil {
		t.Fatal(err)
	}

	// Start slow checkpoint concurrently and verify writes complete WITHOUT waiting 80ms!
	ckptDone := make(chan error, 1)
	go func() {
		_, err := eng1.Checkpoint(ctx)
		ckptDone <- err
	}()
	time.Sleep(15 * time.Millisecond)

	tStart := time.Now()
	p1, _ := json.Marshal(v2KvCmd{K: "k1", V: "during"})
	if _, _, err := eng1.Submit(ctx, "r1", p1); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(tStart)
	if elapsed >= 50*time.Millisecond {
		t.Fatalf("Submit stalled during slow checkpoint upload: %v", elapsed)
	}
	if err := <-ckptDone; err != nil {
		t.Fatalf("checkpoint failed: %v", err)
	}
	eng1.SimulateCrash()

	// Recover on new node and verify BOTH k0 (in snapshot) and k1 (concurrent write during upload) survived!
	auth2 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "async-ckpt", OwnerID: "n2", Address: "127.0.0.1:2"})
	sm2 := newSimpleKVSM()
	eng2, err := rsm.Open(ctx, rsm.Options{
		Domain:       "async-ckpt",
		Backend:      mem,
		Authority:    auth2,
		StateMachine: sm2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close(ctx)

	if sm2.get("k0") != "before" || sm2.get("k1") != "during" {
		t.Fatalf("concurrent write lost across async checkpoint crash: k0=%q k1=%q", sm2.get("k0"), sm2.get("k1"))
	}

	// Warm standby catchup test
	standbySM := newSimpleKVSM()
	lsn, err := rsm.CatchUpStandby(ctx, "async-ckpt", mem, auth2, standbySM)
	if err != nil || lsn < 2 || standbySM.get("k1") != "during" {
		t.Fatalf("standby catchup failed: lsn=%d err=%v k1=%q", lsn, err, standbySM.get("k1"))
	}
}

func TestFencingCallbackAndBlobReader(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 16, EnableCold: true})
	defer mem.Close()

	// BlobReader streaming ReadAt / Seek across multi-chunk blob
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
	seq, err := mem.PutImmutableBlob(ctx, storage.TierCold, "stream-test", "req-s", payload)
	if err != nil {
		t.Fatal(err)
	}
	br, err := storage.OpenBlobReader(ctx, mem, storage.TierCold, seq)
	if err != nil {
		t.Fatal(err)
	}
	if br.Size() != int64(len(payload)) {
		t.Fatalf("size mismatch: %d", br.Size())
	}
	buf := make([]byte, 12)
	if _, err := br.ReadAt(buf, 10); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "abcdefghijkl" {
		t.Fatalf("ReadAt got %q", string(buf))
	}
	_, _ = br.Seek(-6, io.SeekEnd)
	tail, err := io.ReadAll(br)
	if err != nil || string(tail) != "UVWXYZ" {
		t.Fatalf("Seek+ReadAll got %q err=%v", string(tail), err)
	}

	// Fencing triggers OnRoleChange(false, ...)
	var lost atomic.Bool
	auth1 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "fence-cb", OwnerID: "n1", Address: "127.0.0.1:9001"})
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain:       "fence-cb",
		Backend:      mem,
		Authority:    auth1,
		StateMachine: newSimpleKVSM(),
		OnRoleChange: func(isLeader bool, _ uint64, _ string) {
			if !isLeader {
				lost.Store(true)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng1.Close(ctx)

	// New node takes over & fences old WAL blob
	auth2 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "fence-cb", OwnerID: "n2", Address: "127.0.0.1:9002"})
	eng2, err := rsm.Open(ctx, rsm.Options{
		Domain:       "fence-cb",
		Backend:      mem,
		Authority:    auth2,
		StateMachine: newSimpleKVSM(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close(ctx)

	cmd, _ := json.Marshal(v2KvCmd{K: "x", V: "y"})
	_, _, err = eng1.Submit(ctx, "fenced-op", cmd)
	if err == nil || (!errors.Is(err, storage.ErrConflict) && !errors.Is(err, authority.ErrNotLeader) && !errors.Is(err, authority.ErrStaleTerm)) {
		t.Fatalf("expected fencing error on old leader, got %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for !lost.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !lost.Load() {
		t.Fatalf("expected OnRoleChange(false) callback on fenced writer")
	}
	info, ok, err := eng1.LeaderInfo(ctx)
	if err != nil || !ok || info.Address != "127.0.0.1:9002" {
		t.Fatalf("expected LeaderInfo to point to n2, got %+v ok=%v err=%v", info, ok, err)
	}
}
