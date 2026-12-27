package storage

import (
	"context"
	"io"
)

// BlobReader provides streaming io.Reader / io.ReaderAt / io.Seeker over an immutable
// FStore Blob without materializing the entire Blob into RAM or repeatedly querying
// ListBlobChunks on every range read.
type BlobReader struct {
	ctx    context.Context
	b      Backend
	tier   Tier
	chunks []ChunkMeta
	size   int64
	offset int64
}

func OpenBlobReader(ctx context.Context, b Backend, tier Tier, seqID uint64) (*BlobReader, error) {
	chunks, err := b.ListBlobChunks(ctx, tier, seqID)
	if err != nil {
		return nil, err
	}
	var total int64
	for _, ch := range chunks {
		total += int64(ch.Length)
	}
	return &BlobReader{
		ctx:    ctx,
		b:      b,
		tier:   tier,
		chunks: chunks,
		size:   total,
	}, nil
}

func (r *BlobReader) Size() int64 { return r.size }

func (r *BlobReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if off >= r.size {
		return 0, io.EOF
	}
	want := int64(len(p))
	eof := false
	if off+want > r.size {
		want = r.size - off
		eof = true
	}
	reqStart := uint64(off)
	reqEnd := uint64(off + want)

	var pos uint64
	written := 0
	const maxChunkRead = 4 << 20
	for _, ch := range r.chunks {
		cStart := pos
		cEnd := pos + ch.Length
		pos = cEnd
		if cEnd <= reqStart || cStart >= reqEnd {
			continue
		}
		rStart := uint64(0)
		if reqStart > cStart {
			rStart = reqStart - cStart
		}
		rEnd := ch.Length
		if reqEnd < cEnd {
			rEnd = reqEnd - cStart
		}
		for cur := rStart; cur < rEnd; cur += maxChunkRead {
			n := rEnd - cur
			if n > maxChunkRead {
				n = maxChunkRead
			}
			part, err := r.b.ReadChunk(r.ctx, r.tier, ch.ID, cur, n)
			if err != nil {
				return written, err
			}
			copied := copy(p[written:], part)
			written += copied
		}
	}
	if eof {
		return written, io.EOF
	}
	return written, nil
}

func (r *BlobReader) Read(p []byte) (int, error) {
	n, err := r.ReadAt(p, r.offset)
	r.offset += int64(n)
	return n, err
}

func (r *BlobReader) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.offset + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return 0, io.ErrUnexpectedEOF
	}
	if next < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.offset = next
	return next, nil
}
