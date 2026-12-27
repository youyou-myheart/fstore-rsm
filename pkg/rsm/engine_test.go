package rsm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstore-rsm/pkg/wal"
)

type kvCmd struct {
	K string `json:"k"`
	V string `json:"v"`
}

type kvFSM struct {
	mu   sync.RWMutex
	data map[string]string
}

func newKVFSM() *kvFSM { return &kvFSM{data: make(map[string]string)} }

func (f *kvFSM) Apply(lsn uint64, payload []byte) ([]byte, error) {
	var c kvCmd
	if err := json.Unmarshal(payload, &c); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.data[c.K] = c.V
	f.mu.Unlock()
	return []byte(fmt.Sprintf("ok:%d", lsn)), nil
}

func (f *kvFSM) Snapshot() ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return json.Marshal(f.data)
}

func (f *kvFSM) Restore(_ uint64, snap []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data = make(map[string]string)
	if len(snap) == 0 {
		return nil
	}
	return json.Unmarshal(snap, &f.data)
}

func (f *kvFSM) Get(k string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.data[k]
	return v, ok
}

func TestWALFrameRoundTripAndCorruption(t *testing.T) {
	f1 := wal.Frame{
		Kind:         wal.KindHeader,
		Term:         3,
		PreviousBlob: 11,
		SnapshotBlob: 7,
		SnapshotTier: "cold",
		SnapshotLSN:  42,
	}
	f2 := wal.Frame{
		Kind:    wal.KindBatch,
		Term:    3,
		BaseLSN: 43,
		Commands: []wal.Command{
			{LSN: 43, RequestID: "r1", Payload: []byte("hello")},
			{LSN: 44, RequestID: "r2", Payload: []byte("world")},
		},
	}
	b1, err := wal.Encode(f1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := wal.Encode(f2)
	if err != nil {
		t.Fatal(err)
	}
	stream := append(append([]byte(nil), b1...), b2...)
	// Append a truncated partial frame tail (simulating mid-write crash).
	stream = append(stream, b2[:len(b2)/2]...)

	frames, consumed, err := wal.DecodeStream(stream)
	if err != nil {
		t.Fatalf("DecodeStream failed: %v", err)
	}
	if len(frames) != 2 || consumed != len(b1)+len(b2) {
		t.Fatalf("got %d frames consumed=%d want 2/%d", len(frames), consumed, len(b1)+len(b2))
	}
	if frames[1].Commands[1].RequestID != "r2" || string(frames[1].Commands[1].Payload) != "world" {
		t.Fatalf("unexpected decoded command: %+v", frames[1].Commands[1])
	}

	// Flip one bit inside a complete frame and verify CRC catches it.
	bad := append([]byte(nil), b1...)
	bad[len(bad)-1] ^= 0x01
	if _, _, err := wal.DecodeStream(bad); err != wal.ErrCorrupt {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

func TestEngineGroupCommitDedupRolloverCheckpointAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4096, EnableCold: true})
	defer backend.Close()

	fsm1 := newKVFSM()
	auth1 := authority.NewKV(authority.KVOptions{
		Backend: backend, Domain: "part-0", OwnerID: "node-1", Address: "127.0.0.1:7001",
	})
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain:          "part-0",
		Backend:         backend,
		Authority:       auth1,
		StateMachine:    fsm1,
		MaxBatchOps:     16,
		BatchLinger:     2 * time.Millisecond,
		SegmentMaxBytes: 1024, // force multiple rollovers
		ColdCheckpoints: true,
	})
	if err != nil {
		t.Fatalf("Open eng1: %v", err)
	}

	// Concurrent Group-Commit writes.
	const total = 60
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload, _ := json.Marshal(kvCmd{K: fmt.Sprintf("k-%03d", idx), V: fmt.Sprintf("v-%03d", idx)})
			reqID := fmt.Sprintf("req-%03d", idx)
			lsn, reply, err := eng1.Submit(ctx, reqID, payload)
			if err != nil {
				t.Errorf("submit %d: %v", idx, err)
				return
			}
			// Idempotent retry with same reqID must return exact same LSN & reply.
			lsn2, reply2, err := eng1.Submit(ctx, reqID, payload)
			if err != nil || lsn2 != lsn || string(reply2) != string(reply) {
				t.Errorf("dedup mismatch: %d/%s vs %d/%s err=%v", lsn, reply, lsn2, reply2, err)
			}
		}(i)
	}
	wg.Wait()

	if eng1.AppliedLSN() != total {
		t.Fatalf("expected AppliedLSN=%d got %d", total, eng1.AppliedLSN())
	}

	// Trigger cold-tier checkpoint.
	snapID, err := eng1.Checkpoint(ctx)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if snapID == 0 {
		t.Fatal("expected non-zero cold checkpoint blob id")
	}

	// Write 10 more entries AFTER checkpoint, then simulate hard crash!
	for i := total; i < total+10; i++ {
		payload, _ := json.Marshal(kvCmd{K: fmt.Sprintf("k-%03d", i), V: fmt.Sprintf("v-%03d", i)})
		if _, _, err := eng1.Submit(ctx, fmt.Sprintf("req-%03d", i), payload); err != nil {
			t.Fatalf("post-ckpt submit %d: %v", i, err)
		}
	}
	eng1.SimulateCrash()

	// Node-2 takes over, restores cold checkpoint + replays post-checkpoint WAL!
	fsm2 := newKVFSM()
	auth2 := authority.NewKV(authority.KVOptions{
		Backend: backend, Domain: "part-0", OwnerID: "node-2", Address: "127.0.0.1:7002",
	})
	eng2, err := rsm.Open(ctx, rsm.Options{
		Domain:          "part-0",
		Backend:         backend,
		Authority:       auth2,
		StateMachine:    fsm2,
		ColdCheckpoints: true,
	})
	if err != nil {
		t.Fatalf("Open eng2 failover: %v", err)
	}
	defer eng2.Close(ctx)

	if eng2.Term() <= eng1.Term() {
		t.Fatalf("expected higher term on failover: %d vs %d", eng2.Term(), eng1.Term())
	}
	if eng2.AppliedLSN() != total+10 {
		t.Fatalf("expected recovered AppliedLSN=%d got %d", total+10, eng2.AppliedLSN())
	}
	err = eng2.Read(ctx, func() error {
		for i := 0; i < total+10; i++ {
			k := fmt.Sprintf("k-%03d", i)
			v, ok := fsm2.Get(k)
			if !ok || v != fmt.Sprintf("v-%03d", i) {
				return fmt.Errorf("missing/wrong %s: got %q (%v)", k, v, ok)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verified read failed: %v", err)
	}

	// Verify TierBlobToCold helper.
	hotID, err := backend.PutImmutableBlob(ctx, storage.TierHot, "hot-seg-1", "r-hot", []byte("cold-tier-payload"))
	if err != nil {
		t.Fatal(err)
	}
	coldID, err := rsm.TierBlobToCold(ctx, backend, hotID, "cold-seg-1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := backend.ReadBlob(ctx, storage.TierCold, coldID)
	if err != nil || string(got) != "cold-tier-payload" {
		t.Fatalf("cold tier read mismatch: %q err=%v", string(got), err)
	}
}
