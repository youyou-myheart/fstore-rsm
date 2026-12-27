package rsm_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestWarmStandbyIncrementalTailPromoteAndPrometheusMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := storage.NewMemory()
	defer mem.Close()

	auth1 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "warm-sb", OwnerID: "leader", Address: "127.0.0.1:9101"})
	sm1 := newSimpleKVSM()
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain:       "warm-sb",
		Backend:      mem,
		Authority:    auth1,
		StateMachine: sm1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write initial batch
	for i := 0; i < 5; i++ {
		raw, _ := json.Marshal(v2KvCmd{K: fmt.Sprintf("k%d", i), V: fmt.Sprintf("v%d", i)})
		if _, _, err := eng1.Submit(ctx, fmt.Sprintf("init-%d", i), raw); err != nil {
			t.Fatal(err)
		}
	}

	// Start warm standby runner
	auth2 := authority.NewKV(authority.KVOptions{Backend: mem, Domain: "warm-sb", OwnerID: "standby", Address: "127.0.0.1:9102"})
	sm2 := newSimpleKVSM()
	sb := rsm.NewStandbyRunner(rsm.StandbyOptions{
		Domain:       "warm-sb",
		Backend:      mem,
		Authority:    auth2,
		StateMachine: sm2,
		PollInterval: 15 * time.Millisecond,
	})
	if lsn, err := sb.SyncOnce(ctx); err != nil || lsn != 5 {
		t.Fatalf("initial standby sync failed: lsn=%d err=%v", lsn, err)
	}

	// Append more commands -> standby incremental delta tail picks them up via ReadBlobRange!
	sb.Start(ctx)
	for i := 5; i < 10; i++ {
		raw, _ := json.Marshal(v2KvCmd{K: fmt.Sprintf("k%d", i), V: fmt.Sprintf("v%d", i)})
		if _, _, err := eng1.Submit(ctx, fmt.Sprintf("more-%d", i), raw); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(1 * time.Second)
	for sb.AppliedLSN() < 10 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if sb.AppliedLSN() != 10 || sb.DeltaSyncs() == 0 || sm2.get("k9") != "v9" {
		t.Fatalf("incremental standby tail failed: lsn=%d delta=%d k9=%q", sb.AppliedLSN(), sb.DeltaSyncs(), sm2.get("k9"))
	}

	// Verify Prometheus metrics exposition
	var mbuf bytes.Buffer
	eng1.WritePrometheusMetrics(&mbuf)
	if !strings.Contains(mbuf.String(), `rsm_commands_applied_total{domain="warm-sb"} 10`) {
		t.Fatalf("unexpected prometheus metrics:\n%s", mbuf.String())
	}

	// Simulate leader crash -> promote standby to active leader!
	eng1.SimulateCrash()
	eng2, err := sb.Promote(ctx, rsm.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close(ctx)
	raw10, _ := json.Marshal(v2KvCmd{K: "k10", V: "promoted"})
	if _, _, err := eng2.Submit(ctx, "post-promote", raw10); err != nil {
		t.Fatal(err)
	}
	if sm2.get("k10") != "promoted" || sm2.get("k0") != "v0" {
		t.Fatalf("post-promote state mismatch: k0=%q k10=%q", sm2.get("k0"), sm2.get("k10"))
	}
}
