package rsm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstore-rsm/pkg/wal"
)

func BenchmarkWALEncodeDecode(b *testing.B) {
	cmds := make([]wal.Command, 64)
	payload := make([]byte, 256)
	for i := range cmds {
		cmds[i] = wal.Command{LSN: uint64(i + 1), RequestID: fmt.Sprintf("req-%04d", i), Payload: payload}
	}
	f := wal.Frame{Kind: wal.KindBatch, Term: 1, BaseLSN: 1, WrittenUnixMS: time.Now().UnixMilli(), Commands: cmds}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw, err := wal.Encode(f)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err := wal.DecodeStream(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEngineSubmitParallel(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 4 << 20, EnableCold: true})
	defer backend.Close()
	fsm := newKVFSM()
	auth := authority.NewKV(authority.KVOptions{Backend: backend, Domain: "bench-sub", OwnerID: "n1", LeaseTTL: 10 * time.Second})
	eng, err := rsm.Open(ctx, rsm.Options{
		Domain:          "bench-sub",
		Backend:         backend,
		Authority:       auth,
		StateMachine:    fsm,
		MaxBatchOps:     256,
		SegmentMaxBytes: 64 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	payload, _ := json.Marshal(kvCmd{K: "hot-key", V: "benchmark-payload-value-0123456789"})
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := fmt.Sprintf("r-%d", seq.Add(1))
			if _, _, err := eng.Submit(ctx, id, payload); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkEngineReadVerified(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory()
	defer backend.Close()
	fsm := newKVFSM()
	auth := authority.NewKV(authority.KVOptions{Backend: backend, Domain: "bench-rd", OwnerID: "n1", LeaseTTL: 10 * time.Second})
	eng, err := rsm.Open(ctx, rsm.Options{Domain: "bench-rd", Backend: backend, Authority: auth, StateMachine: fsm})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close(ctx)

	payload, _ := json.Marshal(kvCmd{K: "k1", V: "v1"})
	if _, _, err := eng.Submit(ctx, "init-1", payload); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := eng.Read(ctx, func() error {
			_, _ = fsm.Get("k1")
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}
