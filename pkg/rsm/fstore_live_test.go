//go:build fstore && fha

package rsm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/rsm"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestLiveFStoreAndFHAEndToEnd(t *testing.T) {
	master := os.Getenv("FSTORE_MASTER")
	hotPool := os.Getenv("FSTORE_HOT_POOL")
	coldPool := os.Getenv("FSTORE_COLD_POOL")
	votersRaw := os.Getenv("FSTORE_FHA_VOTERS")
	if master == "" || hotPool == "" {
		t.Skip("set FSTORE_MASTER and FSTORE_HOT_POOL to run live FStore integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	backend, err := storage.OpenFStore(storage.FStoreOptions{
		Master:   master,
		HotPool:  hotPool,
		ColdPool: coldPool,
		Timeout:  10 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenFStore: %v", err)
	}
	defer backend.Close()

	// 1. Live KVAuthority + Group Commit WAL + Cold Checkpoint + Crash Failover on real FStore.
	domain := fmt.Sprintf("live-kv-%d", time.Now().UnixNano())
	fsm1 := newKVFSM()
	auth1 := authority.NewKV(authority.KVOptions{
		Backend: backend, Domain: domain, OwnerID: "live-n1", Address: "127.0.0.1:7101", LeaseTTL: 5 * time.Second,
	})
	eng1, err := rsm.Open(ctx, rsm.Options{
		Domain: domain, Backend: backend, Authority: auth1, StateMachine: fsm1, ColdCheckpoints: coldPool != "",
	})
	if err != nil {
		t.Fatalf("rsm.Open live eng1: %v", err)
	}

	for i := 0; i < 20; i++ {
		p, _ := json.Marshal(kvCmd{K: fmt.Sprintf("live-k-%d", i), V: fmt.Sprintf("live-v-%d", i)})
		if _, _, err := eng1.Submit(ctx, fmt.Sprintf("live-req-%d", i), p); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}
	if _, err := eng1.Checkpoint(ctx); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	for i := 20; i < 25; i++ {
		p, _ := json.Marshal(kvCmd{K: fmt.Sprintf("live-k-%d", i), V: fmt.Sprintf("live-v-%d", i)})
		if _, _, err := eng1.Submit(ctx, fmt.Sprintf("live-req-%d", i), p); err != nil {
			t.Fatalf("post-ckpt Submit %d: %v", i, err)
		}
	}
	eng1.SimulateCrash()

	fsm2 := newKVFSM()
	auth2 := authority.NewKV(authority.KVOptions{
		Backend: backend, Domain: domain, OwnerID: "live-n2", Address: "127.0.0.1:7102", LeaseTTL: 5 * time.Second,
	})
	eng2, err := rsm.Open(ctx, rsm.Options{
		Domain: domain, Backend: backend, Authority: auth2, StateMachine: fsm2, ColdCheckpoints: coldPool != "",
	})
	if err != nil {
		t.Fatalf("rsm.Open live eng2 failover: %v", err)
	}
	defer eng2.Close(ctx)
	if eng2.AppliedLSN() != 25 {
		t.Fatalf("expected 25 recovered ops, got %d", eng2.AppliedLSN())
	}
	for i := 0; i < 25; i++ {
		v, ok := fsm2.Get(fmt.Sprintf("live-k-%d", i))
		if !ok || v != fmt.Sprintf("live-v-%d", i) {
			t.Fatalf("recovered value mismatch for live-k-%d: %q (%v)", i, v, ok)
		}
	}
	t.Logf("PASS live FStore KVAuthority + GroupCommit WAL + Cold Checkpoint + Crash Recovery (25 ops)")

	// 2. Live native 5-voter FHA Authority test when FSTORE_FHA_VOTERS is supplied.
	if votersRaw == "" {
		return
	}
	parts := strings.Split(votersRaw, ",")
	if len(parts) != 5 {
		t.Fatalf("FSTORE_FHA_VOTERS must have 5 endpoints, got %d", len(parts))
	}
	var voters [5]string
	copy(voters[:], parts)
	fhaGroup := fmt.Sprintf("rsm-live-fha-%d", time.Now().UnixNano())
	fhaDomain := "fha-domain-0"

	fhaAuth1, err := authority.NewFHA(ctx, authority.FHAOptions{
		Master: master, Provision: true, Bootstrap: true,
		Group: fhaGroup, NodeID: "fha-n1", Address: "127.0.0.1:7201", Voters: voters,
	})
	if err != nil {
		t.Fatalf("NewFHA n1: %v", err)
	}
	fhaFSM1 := newKVFSM()
	fhaEng1, err := rsm.Open(ctx, rsm.Options{
		Domain: fhaDomain, Backend: backend, Authority: fhaAuth1, StateMachine: fhaFSM1, ColdCheckpoints: coldPool != "",
	})
	if err != nil {
		_ = fhaAuth1.Close()
		t.Fatalf("rsm.Open FHA eng1: %v", err)
	}
	for i := 0; i < 10; i++ {
		p, _ := json.Marshal(kvCmd{K: fmt.Sprintf("fha-k-%d", i), V: fmt.Sprintf("fha-v-%d", i)})
		if _, _, err := fhaEng1.Submit(ctx, fmt.Sprintf("fha-req-%d", i), p); err != nil {
			t.Fatalf("FHA Submit %d: %v", i, err)
		}
	}
	if err := fhaAuth1.Checkpoint(ctx); err != nil {
		t.Fatalf("FHA Checkpoint: %v", err)
	}
	fhaEng1.SimulateCrash()

	fhaAuth2, err := authority.NewFHA(ctx, authority.FHAOptions{
		Master: master, Provision: false, Bootstrap: false,
		Group: fhaGroup, NodeID: "fha-n2", Address: "127.0.0.1:7202", Voters: voters,
	})
	if err != nil {
		t.Fatalf("NewFHA n2: %v", err)
	}
	fhaFSM2 := newKVFSM()
	fhaEng2, err := rsm.Open(ctx, rsm.Options{
		Domain: fhaDomain, Backend: backend, Authority: fhaAuth2, StateMachine: fhaFSM2, ColdCheckpoints: coldPool != "",
	})
	if err != nil {
		_ = fhaAuth2.Close()
		t.Fatalf("rsm.Open FHA eng2 failover: %v", err)
	}
	defer fhaEng2.Close(ctx)
	if fhaEng2.AppliedLSN() != 10 {
		t.Fatalf("FHA expected 10 recovered ops, got %d", fhaEng2.AppliedLSN())
	}
	t.Logf("PASS live FStore 5-voter FHA Paxos Authority + WAL Failover Recovery (10 ops)")
}
