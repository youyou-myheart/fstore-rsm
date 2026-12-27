package authority_test

import (
	"context"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestKVAuthorityZeroRPCReadLeaseAndSplitBrainFencing(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	a1 := authority.NewKV(authority.KVOptions{
		Backend: fb, Domain: "auth-test", OwnerID: "n1", Address: "127.0.0.1:7001", LeaseTTL: 2 * time.Second,
	})
	defer a1.Close()

	t1, err := a1.Campaign(ctx)
	if err != nil || t1 != 1 {
		t.Fatalf("Campaign a1: term=%d err=%v", t1, err)
	}
	if err := a1.PublishRoot(ctx, authority.RootRecord{Domain: "auth-test", Term: t1, HeadBlobID: 100}); err != nil {
		t.Fatalf("PublishRoot a1: %v", err)
	}

	// Verify local read-lease window performs 0 KeepAlive network RPCs for 1000 checks!
	fb.ResetCounts()
	for i := 0; i < 1000; i++ {
		if err := a1.VerifyLease(ctx, t1); err != nil {
			t.Fatalf("VerifyLease %d: %v", i, err)
		}
	}
	if kc := fb.Count("KeepAlive"); kc != 0 {
		t.Fatalf("expected 0 KeepAlive RPCs within local lease window, got %d", kc)
	}

	// Node-2 campaigns -> increments term to 2 -> fences stale Node-1 PublishRoot!
	a2 := authority.NewKV(authority.KVOptions{
		Backend: fb, Domain: "auth-test", OwnerID: "n2", Address: "127.0.0.1:7002", LeaseTTL: 2 * time.Second,
	})
	defer a2.Close()

	t2, err := a2.Campaign(ctx)
	if err != nil || t2 != 2 {
		t.Fatalf("Campaign a2: term=%d err=%v", t2, err)
	}
	if err := a1.PublishRoot(ctx, authority.RootRecord{Domain: "auth-test", Term: t1, HeadBlobID: 101}); err != authority.ErrStaleTerm {
		t.Fatalf("expected ErrStaleTerm for zombie n1, got %v", err)
	}
	if a1.Status(ctx).Leader {
		t.Fatal("zombie n1 should have stepped down after fencing conflict")
	}

	// StepDown immediately invalidates local lease window.
	if err := a2.StepDown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a2.VerifyLease(ctx, t2); err != authority.ErrNotLeader {
		t.Fatalf("expected ErrNotLeader after StepDown, got %v", err)
	}
}
