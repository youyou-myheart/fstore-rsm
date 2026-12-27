package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

const (
	Magic          = "RSM2"
	HeaderSize     = 12 // 4B magic + 4B body len + 4B Castagnoli CRC32C
	MaxFrameBytes  = 16 << 20
	KindHeader     = uint8(1)
	KindBatch      = uint8(2)
	KindNextSeg    = uint8(3)
	KindCheckpoint = uint8(4)
)

var (
	crcTable   = crc32.MakeTable(crc32.Castagnoli)
	ErrCorrupt = errors.New("wal: corrupt RSM2 frame")
)

// Command is one logical state-machine operation recorded inside a Group-Commit batch.
type Command struct {
	LSN       uint64
	RequestID string
	Payload   []byte
}

// Frame is the binary unit persisted to an append-only FStore Blob WAL segment.
type Frame struct {
	Kind           uint8
	Term           uint64
	BaseLSN        uint64
	PreviousBlob   uint64
	SnapshotBlob   uint64
	SnapshotTier   string // "hot" or "cold"
	SnapshotLSN    uint64
	NextBlob       uint64
	WrittenUnixMS  int64
	Commands       []Command
	GarbageBlobs   []uint64
}

// Encode serializes a Frame into a length-prefixed, CRC32C-protected RSM2 record.
func Encode(f Frame) ([]byte, error) {
	// Fixed body: 1(kind) + 8*7 + 4(tier len) + len(tier) + 4(cmd count) + 4(gc count)
	bodySize := 1 + 56 + 4 + len(f.SnapshotTier) + 4 + 4 + len(f.GarbageBlobs)*8
	for _, c := range f.Commands {
		bodySize += 8 + 4 + len(c.RequestID) + 4 + len(c.Payload)
	}
	if bodySize > MaxFrameBytes {
		return nil, errors.New("wal: frame exceeds MaxFrameBytes")
	}
	out := make([]byte, HeaderSize+bodySize)
	copy(out[0:4], Magic)
	binary.LittleEndian.PutUint32(out[4:8], uint32(bodySize))

	p := out[HeaderSize:]
	off := 0
	p[off] = f.Kind
	off++
	binary.LittleEndian.PutUint64(p[off:], f.Term)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.BaseLSN)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.PreviousBlob)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.SnapshotBlob)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.SnapshotLSN)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.NextBlob)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], uint64(f.WrittenUnixMS))
	off += 8

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.SnapshotTier)))
	off += 4
	off += copy(p[off:], f.SnapshotTier)

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.Commands)))
	off += 4
	for _, c := range f.Commands {
		binary.LittleEndian.PutUint64(p[off:], c.LSN)
		off += 8
		binary.LittleEndian.PutUint32(p[off:], uint32(len(c.RequestID)))
		off += 4
		off += copy(p[off:], c.RequestID)
		binary.LittleEndian.PutUint32(p[off:], uint32(len(c.Payload)))
		off += 4
		off += copy(p[off:], c.Payload)
	}

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.GarbageBlobs)))
	off += 4
	for _, g := range f.GarbageBlobs {
		binary.LittleEndian.PutUint64(p[off:], g)
		off += 8
	}

	sum := crc32.Checksum(p, crcTable)
	binary.LittleEndian.PutUint32(out[8:12], sum)
	return out, nil
}

// DecodeStream decodes all complete, CRC-valid RSM2 frames from a raw segment byte slice.
// An incomplete trailing frame (e.g., from a crashed partial append) is safely ignored,
// whereas any complete frame with bad magic or CRC returns ErrCorrupt.
func DecodeStream(data []byte) ([]Frame, int, error) {
	var frames []Frame
	off := 0
	for off < len(data) {
		rem := len(data) - off
		if rem < HeaderSize {
			// Truncated tail header after crash.
			break
		}
		if string(data[off:off+4]) != Magic {
			return nil, off, ErrCorrupt
		}
		bodyLen := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
		if bodyLen <= 0 || bodyLen > MaxFrameBytes {
			return nil, off, ErrCorrupt
		}
		if rem < HeaderSize+bodyLen {
			// Incomplete trailing frame body.
			break
		}
		wantCRC := binary.LittleEndian.Uint32(data[off+8 : off+12])
		body := data[off+HeaderSize : off+HeaderSize+bodyLen]
		if crc32.Checksum(body, crcTable) != wantCRC {
			return nil, off, ErrCorrupt
		}
		f, err := decodeBody(body)
		if err != nil {
			return nil, off, err
		}
		frames = append(frames, f)
		off += HeaderSize + bodyLen
	}
	return frames, off, nil
}

func decodeBody(p []byte) (Frame, error) {
	if len(p) < 1+56+4 {
		return Frame{}, ErrCorrupt
	}
	var f Frame
	off := 0
	f.Kind = p[off]
	off++
	f.Term = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.BaseLSN = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.PreviousBlob = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.SnapshotBlob = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.SnapshotLSN = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.NextBlob = binary.LittleEndian.Uint64(p[off:])
	off += 8
	f.WrittenUnixMS = int64(binary.LittleEndian.Uint64(p[off:]))
	off += 8

	if off+4 > len(p) {
		return Frame{}, ErrCorrupt
	}
	tierLen := int(binary.LittleEndian.Uint32(p[off:]))
	off += 4
	if off+tierLen+4 > len(p) {
		return Frame{}, ErrCorrupt
	}
	f.SnapshotTier = string(p[off : off+tierLen])
	off += tierLen

	cmdCount := int(binary.LittleEndian.Uint32(p[off:]))
	off += 4
	if cmdCount < 0 || cmdCount > 1<<20 {
		return Frame{}, ErrCorrupt
	}
	if cmdCount > 0 {
		f.Commands = make([]Command, cmdCount)
	}
	for i := 0; i < cmdCount; i++ {
		if off+12 > len(p) {
			return Frame{}, ErrCorrupt
		}
		lsn := binary.LittleEndian.Uint64(p[off:])
		off += 8
		ridLen := int(binary.LittleEndian.Uint32(p[off:]))
		off += 4
		if off+ridLen+4 > len(p) {
			return Frame{}, ErrCorrupt
		}
		rid := string(p[off : off+ridLen])
		off += ridLen
		payLen := int(binary.LittleEndian.Uint32(p[off:]))
		off += 4
		if off+payLen > len(p) {
			return Frame{}, ErrCorrupt
		}
		payload := append([]byte(nil), p[off:off+payLen]...)
		off += payLen
		f.Commands[i] = Command{LSN: lsn, RequestID: rid, Payload: payload}
	}

	if off+4 > len(p) {
		return Frame{}, ErrCorrupt
	}
	gcCount := int(binary.LittleEndian.Uint32(p[off:]))
	off += 4
	if gcCount < 0 || off+gcCount*8 > len(p) {
		return Frame{}, ErrCorrupt
	}
	if gcCount > 0 {
		f.GarbageBlobs = make([]uint64, gcCount)
		for i := 0; i < gcCount; i++ {
			f.GarbageBlobs[i] = binary.LittleEndian.Uint64(p[off:])
			off += 8
		}
	}
	return f, nil
}
