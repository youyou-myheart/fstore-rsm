package wal_test

import (
	"bytes"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/wal"
)

func TestWALFrameUnitBoundaries(t *testing.T) {
	// 1. Empty stream.
	frames, consumed, err := wal.DecodeStream(nil)
	if err != nil || len(frames) != 0 || consumed != 0 {
		t.Fatalf("empty stream: frames=%d consumed=%d err=%v", len(frames), consumed, err)
	}

	// 2. Round-trip with garbage blobs and empty payload command.
	f := wal.Frame{
		Kind:         wal.KindBatch,
		Term:         9,
		BaseLSN:      100,
		PreviousBlob: 5,
		SnapshotBlob: 3,
		SnapshotTier: "cold",
		SnapshotLSN:  99,
		NextBlob:     12,
		GarbageBlobs: []uint64{1, 2, 4},
		Commands: []wal.Command{
			{LSN: 100, RequestID: "empty-pay", Payload: nil},
			{LSN: 101, RequestID: "bin-pay", Payload: []byte{0x00, 0xff, 0x01, 0xfe}},
		},
	}
	raw, err := wal.Encode(f)
	if err != nil {
		t.Fatal(err)
	}
	dec, n, err := wal.DecodeStream(raw)
	if err != nil || n != len(raw) || len(dec) != 1 {
		t.Fatalf("decode failed: len=%d n=%d err=%v", len(dec), n, err)
	}
	if dec[0].Term != 9 || len(dec[0].GarbageBlobs) != 3 || !bytes.Equal(dec[0].Commands[1].Payload, []byte{0x00, 0xff, 0x01, 0xfe}) {
		t.Fatalf("mismatch: %+v", dec[0])
	}

	// 3. Truncated header (< 12 bytes) -> safe tail stop.
	dec2, n2, err := wal.DecodeStream(raw[:5])
	if err != nil || len(dec2) != 0 || n2 != 0 {
		t.Fatalf("truncated header: len=%d n=%d err=%v", len(dec2), n2, err)
	}

	// 4. Bad magic -> ErrCorrupt.
	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	if _, _, err := wal.DecodeStream(badMagic); err != wal.ErrCorrupt {
		t.Fatalf("expected ErrCorrupt for bad magic, got %v", err)
	}

	// 5. Oversized frame rejection.
	big := wal.Frame{Kind: wal.KindBatch, Commands: []wal.Command{{LSN: 1, Payload: make([]byte, wal.MaxFrameBytes+1)}}}
	if _, err := wal.Encode(big); err == nil {
		t.Fatal("expected error for frame > MaxFrameBytes")
	}
}
