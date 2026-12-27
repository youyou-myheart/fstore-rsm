package storage_test

import (
	"context"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestMemoryBackendCASLeaseWatchAndTiering(t *testing.T) {
	ctx := context.Background()
	b := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 512, EnableCold: true})
	defer b.Close()

	g := b.Group([]byte("grp-a"))
	l, err := g.GrantLease(ctx, "sess-1", "l-1", 2*time.Second)
	if err != nil || l.ID == 0 {
		t.Fatalf("GrantLease: %+v err=%v", l, err)
	}
	if _, err := b.KeepAlive(ctx, l); err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}

	res, err := g.ConditionalWrite(ctx, "cw-1",
		[]storage.Compare{{Key: []byte("k1"), Exists: storage.BoolPtr(false)}},
		[]storage.Mutation{{Key: []byte("k1"), Value: []byte("v1")}},
		&l,
	)
	if err != nil || !res.Matched {
		t.Fatalf("CAS insert: %+v err=%v", res, err)
	}
	// Duplicate requestID must be idempotent.
	res2, err := g.ConditionalWrite(ctx, "cw-1",
		[]storage.Compare{{Key: []byte("k1"), Exists: storage.BoolPtr(false)}},
		[]storage.Mutation{{Key: []byte("k1"), Value: []byte("v1")}},
		&l,
	)
	if err != nil || !res2.Matched || res2.LSN != res.LSN {
		t.Fatalf("CAS idempotent replay failed: %+v err=%v", res2, err)
	}

	// Watch must observe k1 put.
	wres, err := g.Watch(ctx, []byte("k"), 1, 10, 0)
	if err != nil || len(wres.Events) != 1 || string(wres.Events[0].Value) != "v1" {
		t.Fatalf("Watch unexpected: %+v err=%v", wres, err)
	}

	// Revoking lease must block subsequent guarded CAS.
	if err := b.RevokeLease(ctx, l); err != nil {
		t.Fatal(err)
	}
	if _, err := g.ConditionalWrite(ctx, "cw-2", nil, []storage.Mutation{{Key: []byte("k2"), Value: []byte("v2")}}, &l); err != storage.ErrLeaseExpired {
		t.Fatalf("expected ErrLeaseExpired after revoke, got %v", err)
	}
}
