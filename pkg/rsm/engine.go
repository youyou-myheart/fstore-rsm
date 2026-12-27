package rsm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstore-rsm/pkg/wal"
)

var (
	ErrClosed = errors.New("rsm: engine closed")
)

// StateMachine is implemented by upper-layer systems (FStream, FTSDB, etc.).
// All callbacks are serialized by Engine; Snapshot must be deterministic for a given LSN.
type StateMachine interface {
	Apply(lsn uint64, payload []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(lsn uint64, snapshot []byte) error
}

// Options tunes Group Commit batching, segment rollover, checkpointing, and EC tiering.
type Options struct {
	Domain          string
	Backend         storage.Backend
	Authority       authority.Authority
	StateMachine    StateMachine
	MaxBatchOps     int
	MaxBatchBytes   int
	BatchLinger     time.Duration // 0 = greedy zero-linger coalescing (best latency + concurrent batching)
	SegmentMaxBytes uint64
	CheckpointOps   uint64 // auto-checkpoint after N commands (0 = manual only)
	ColdCheckpoints bool   // store checkpoints in Cold/EC pool when available
	MaxDedupEntries int    // bounded dedup cache size (default 65536)
}

// EngineStats exposes runtime throughput and durability counters.
type EngineStats struct {
	BatchesCommitted uint64
	CommandsApplied  uint64
	DedupHits        uint64
	Rollovers        uint64
	Checkpoints      uint64
	BytesAppended    uint64
}

type submitResult struct {
	lsn   uint64
	reply []byte
	err   error
}

type pendingOp struct {
	ctx       context.Context
	requestID string
	payload   []byte
	done      chan submitResult
}

type dedupEntry struct {
	lsn   uint64
	reply []byte
}

// Engine drives a replicated, group-committed, crash-recoverable StateMachine backed
// by FStore append-only Blob WAL segments and an Authority (KV CAS or native FHA).
type Engine struct {
	opts Options

	mu              sync.RWMutex
	term            uint64
	appliedLSN      uint64
	opsSinceCkpt    uint64
	writer          storage.BlobWriter
	activeBytes     uint64
	activeBlobs     []uint64 // ordered chain of WAL blobs since last checkpoint
	snapshotBlob    uint64
	snapshotTier    storage.Tier
	snapshotLSN     uint64
	dedup           map[string]dedupEntry
	dedupOrder      []string
	closed          bool

	submitCh chan *pendingOp
	stopCh   chan struct{}
	wg       sync.WaitGroup
	blobSeq  atomic.Uint64

	batchesCommitted atomic.Uint64
	commandsApplied  atomic.Uint64
	dedupHits        atomic.Uint64
	rollovers        atomic.Uint64
	checkpoints      atomic.Uint64
	bytesAppended    atomic.Uint64
}

// Open recovers state from the Authority root (if present), campaigns for leadership,
// opens a new active WAL segment, and starts the Group-Commit worker loop.
func Open(ctx context.Context, o Options) (*Engine, error) {
	if o.Domain == "" || o.Backend == nil || o.Authority == nil || o.StateMachine == nil {
		return nil, errors.New("rsm: Domain, Backend, Authority, and StateMachine are required")
	}
	if o.MaxBatchOps <= 0 {
		o.MaxBatchOps = 256
	}
	if o.MaxBatchBytes <= 0 {
		o.MaxBatchBytes = 4 << 20
	}
	if o.SegmentMaxBytes == 0 {
		o.SegmentMaxBytes = 32 << 20
	}
	if o.MaxDedupEntries <= 0 {
		o.MaxDedupEntries = 65536
	}

	e := &Engine{
		opts:     o,
		dedup:    make(map[string]dedupEntry),
		submitCh: make(chan *pendingOp, 1024),
		stopCh:   make(chan struct{}),
	}
	if err := e.becomeLeaderAndRecover(ctx); err != nil {
		return nil, err
	}
	e.wg.Add(1)
	go e.commitLoop()
	return e, nil
}

func (e *Engine) becomeLeaderAndRecover(ctx context.Context) error {
	term, err := e.opts.Authority.Campaign(ctx)
	if err != nil {
		return fmt.Errorf("rsm campaign: %w", err)
	}
	rec, exists, err := e.opts.Authority.CurrentRoot(ctx, e.opts.Domain)
	if err != nil {
		return fmt.Errorf("rsm read root: %w", err)
	}

	var prevBlob uint64
	if exists && rec.HeadBlobID != 0 {
		// Fence & finalize previous head segment before replaying.
		_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, rec.HeadBlobID)
		if err := e.recoverFromRoot(ctx, rec); err != nil {
			return fmt.Errorf("rsm recover: %w", err)
		}
		prevBlob = rec.HeadBlobID
	}

	// Open fresh active WAL segment for this term.
	w, err := e.openSegment(ctx, term, prevBlob, e.snapshotBlob, e.snapshotTier, e.snapshotLSN, e.appliedLSN)
	if err != nil {
		return err
	}
	e.mu.Lock()
	e.term = term
	e.writer = w
	e.activeBlobs = append(e.activeBlobs, w.SeqID())
	e.mu.Unlock()

	pub := authority.RootRecord{
		Domain:       e.opts.Domain,
		Term:         term,
		HeadBlobID:   w.SeqID(),
		SnapshotBlob: e.snapshotBlob,
		SnapshotTier: string(e.snapshotTier),
		SnapshotLSN:  e.snapshotLSN,
	}
	if err := e.opts.Authority.PublishRoot(ctx, pub); err != nil {
		_ = w.Release(ctx)
		return fmt.Errorf("rsm publish root: %w", err)
	}
	return nil
}

func (e *Engine) recoverFromRoot(ctx context.Context, root authority.RootRecord) error {
	// Walk backward through WAL segment chain until we reach the checkpoint boundary or genesis.
	type segData struct {
		seqID  uint64
		frames []wal.Frame
	}
	var chain []segData
	seen := make(map[uint64]bool)
	cur := root.HeadBlobID
	var snapBlob uint64 = root.SnapshotBlob
	var snapTier storage.Tier = storage.Tier(root.SnapshotTier)
	var snapLSN uint64 = root.SnapshotLSN

	for cur != 0 && !seen[cur] {
		seen[cur] = true
		raw, err := e.opts.Backend.ReadBlob(ctx, storage.TierHot, cur)
		if err != nil {
			return fmt.Errorf("read wal blob %d: %w", cur, err)
		}
		frames, _, err := wal.DecodeStream(raw)
		if err != nil {
			return fmt.Errorf("decode wal blob %d: %w", cur, err)
		}
		chain = append(chain, segData{seqID: cur, frames: frames})
		var prev uint64
		if len(frames) > 0 && frames[0].Kind == wal.KindHeader {
			prev = frames[0].PreviousBlob
			if frames[0].SnapshotBlob != 0 && frames[0].SnapshotLSN >= snapLSN {
				snapBlob = frames[0].SnapshotBlob
				snapTier = storage.Tier(frames[0].SnapshotTier)
				snapLSN = frames[0].SnapshotLSN
				// We have a snapshot at or after this header; no need to walk older segments.
				if prev == 0 || frames[0].BaseLSN <= snapLSN {
					break
				}
			}
		}
		cur = prev
	}

	if snapTier == "" {
		snapTier = storage.TierHot
	}
	if snapBlob != 0 {
		snapBytes, err := e.opts.Backend.ReadBlob(ctx, snapTier, snapBlob)
		if err != nil {
			return fmt.Errorf("read snapshot blob %d (%s): %w", snapBlob, snapTier, err)
		}
		if err := e.opts.StateMachine.Restore(snapLSN, snapBytes); err != nil {
			return fmt.Errorf("restore snapshot lsn=%d: %w", snapLSN, err)
		}
		e.appliedLSN = snapLSN
		e.snapshotBlob = snapBlob
		e.snapshotTier = snapTier
		e.snapshotLSN = snapLSN
	} else {
		if err := e.opts.StateMachine.Restore(0, nil); err != nil {
			return err
		}
		e.appliedLSN = 0
	}

	// Replay chain from oldest to newest.
	for i := len(chain) - 1; i >= 0; i-- {
		e.activeBlobs = append(e.activeBlobs, chain[i].seqID)
		for _, f := range chain[i].frames {
			if f.Kind != wal.KindBatch {
				continue
			}
			for _, cmd := range f.Commands {
				if cmd.LSN <= e.appliedLSN {
					continue
				}
				reply, err := e.opts.StateMachine.Apply(cmd.LSN, cmd.Payload)
				if err != nil {
					return fmt.Errorf("replay apply lsn=%d: %w", cmd.LSN, err)
				}
				e.appliedLSN = cmd.LSN
				if cmd.RequestID != "" {
					e.dedup[cmd.RequestID] = dedupEntry{lsn: cmd.LSN, reply: reply}
				}
			}
		}
	}
	return nil
}

func (e *Engine) openSegment(ctx context.Context, term, prevBlob, snapBlob uint64, snapTier storage.Tier, snapLSN, baseLSN uint64) (storage.BlobWriter, error) {
	name := fmt.Sprintf("rsm-%s-t%d-s%d-%d", e.opts.Domain, term, e.blobSeq.Add(1), time.Now().UnixNano())
	w, err := e.opts.Backend.CreateBlob(ctx, storage.TierHot, name, name)
	if err != nil {
		return nil, err
	}
	hdr := wal.Frame{
		Kind:          wal.KindHeader,
		Term:          term,
		BaseLSN:       baseLSN,
		PreviousBlob:  prevBlob,
		SnapshotBlob:  snapBlob,
		SnapshotTier:  string(snapTier),
		SnapshotLSN:   snapLSN,
		WrittenUnixMS: time.Now().UnixMilli(),
	}
	encoded, err := wal.Encode(hdr)
	if err != nil {
		_ = w.Release(ctx)
		return nil, err
	}
	n, err := w.Append(ctx, encoded)
	if err != nil {
		_ = w.Release(ctx)
		return nil, err
	}
	e.activeBytes = n
	return w, nil
}

// Submit appends a command via the Group-Commit pipeline and applies it to StateMachine.
func (e *Engine) Submit(ctx context.Context, requestID string, payload []byte) (uint64, []byte, error) {
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return 0, nil, ErrClosed
	}
	if requestID != "" {
		if prev, ok := e.dedup[requestID]; ok {
			e.mu.RUnlock()
			e.dedupHits.Add(1)
			return prev.lsn, append([]byte(nil), prev.reply...), nil
		}
	}
	e.mu.RUnlock()

	op := &pendingOp{
		ctx:       ctx,
		requestID: requestID,
		payload:   append([]byte(nil), payload...),
		done:      make(chan submitResult, 1),
	}
	select {
	case e.submitCh <- op:
	case <-e.stopCh:
		return 0, nil, ErrClosed
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	select {
	case res := <-op.done:
		return res.lsn, res.reply, res.err
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

// Read executes a strongly consistent read after verifying leadership lease before & after.
func (e *Engine) Read(ctx context.Context, fn func() error) error {
	e.mu.RLock()
	term := e.term
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if err := e.opts.Authority.VerifyLease(ctx, term); err != nil {
		return err
	}
	e.mu.RLock()
	err := fn()
	termAfter := e.term
	e.mu.RUnlock()
	if err != nil {
		return err
	}
	if termAfter != term {
		return authority.ErrStaleTerm
	}
	return e.opts.Authority.VerifyLease(ctx, term)
}

func (e *Engine) recordDedupLocked(reqID string, entry dedupEntry) {
	if reqID == "" {
		return
	}
	if _, exists := e.dedup[reqID]; !exists {
		e.dedupOrder = append(e.dedupOrder, reqID)
	}
	e.dedup[reqID] = entry
	if len(e.dedupOrder) > e.opts.MaxDedupEntries {
		evict := e.dedupOrder[0]
		e.dedupOrder = e.dedupOrder[1:]
		delete(e.dedup, evict)
	}
}

func (e *Engine) commitLoop() {
	defer e.wg.Done()
	batch := make([]*pendingOp, 0, e.opts.MaxBatchOps)
	for {
		select {
		case <-e.stopCh:
			e.drainPending(ErrClosed)
			return
		case first := <-e.submitCh:
			batch = append(batch[:0], first)
			batchBytes := len(first.payload)
			// Greedy non-blocking drain first (zero timer allocation under burst load).
		greedy:
			for len(batch) < e.opts.MaxBatchOps && batchBytes < e.opts.MaxBatchBytes {
				select {
				case next := <-e.submitCh:
					batch = append(batch, next)
					batchBytes += len(next.payload)
				default:
					break greedy
				}
			}
			// Optional linger only if explicitly configured and batch is still small.
			if e.opts.BatchLinger > 0 && len(batch) < e.opts.MaxBatchOps && batchBytes < e.opts.MaxBatchBytes {
				timer := time.NewTimer(e.opts.BatchLinger)
			linger:
				for len(batch) < e.opts.MaxBatchOps && batchBytes < e.opts.MaxBatchBytes {
					select {
					case next := <-e.submitCh:
						batch = append(batch, next)
						batchBytes += len(next.payload)
					case <-timer.C:
						break linger
					case <-e.stopCh:
						break linger
					}
				}
				timer.Stop()
			}
			e.processBatch(batch)
		}
	}
}

func (e *Engine) drainPending(err error) {
	for {
		select {
		case op := <-e.submitCh:
			op.done <- submitResult{err: err}
		default:
			return
		}
	}
}

func (e *Engine) processBatch(batch []*pendingOp) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		for _, op := range batch {
			op.done <- submitResult{err: ErrClosed}
		}
		return
	}

	if err := e.opts.Authority.VerifyLease(ctx, e.term); err != nil {
		for _, op := range batch {
			op.done <- submitResult{err: err}
		}
		return
	}

	// Split already-deduplicated ops from fresh ops.
	type liveOp struct {
		op  *pendingOp
		lsn uint64
	}
	var toCommit []liveOp
	nextLSN := e.appliedLSN
	seenInBatch := make(map[string]int)
	var dupInBatch []struct {
		op      *pendingOp
		origIdx int
	}

	for _, op := range batch {
		if op.requestID != "" {
			if prev, ok := e.dedup[op.requestID]; ok {
				op.done <- submitResult{lsn: prev.lsn, reply: append([]byte(nil), prev.reply...)}
				continue
			}
			if idx, ok := seenInBatch[op.requestID]; ok {
				dupInBatch = append(dupInBatch, struct {
					op      *pendingOp
					origIdx int
				}{op: op, origIdx: idx})
				continue
			}
		}
		nextLSN++
		if op.requestID != "" {
			seenInBatch[op.requestID] = len(toCommit)
		}
		toCommit = append(toCommit, liveOp{op: op, lsn: nextLSN})
	}

	if len(toCommit) == 0 {
		return
	}

	cmds := make([]wal.Command, len(toCommit))
	for i, item := range toCommit {
		cmds[i] = wal.Command{
			LSN:       item.lsn,
			RequestID: item.op.requestID,
			Payload:   item.op.payload,
		}
	}
	frame := wal.Frame{
		Kind:          wal.KindBatch,
		Term:          e.term,
		BaseLSN:       toCommit[0].lsn,
		WrittenUnixMS: time.Now().UnixMilli(),
		Commands:      cmds,
	}
	encoded, err := wal.Encode(frame)
	if err != nil {
		for _, item := range toCommit {
			item.op.done <- submitResult{err: err}
		}
		for _, d := range dupInBatch {
			d.op.done <- submitResult{err: err}
		}
		return
	}

	length, err := e.writer.Append(ctx, encoded)
	if err != nil {
		for _, item := range toCommit {
			item.op.done <- submitResult{err: err}
		}
		for _, d := range dupInBatch {
			d.op.done <- submitResult{err: err}
		}
		return
	}
	e.activeBytes = length
	e.batchesCommitted.Add(1)
	e.bytesAppended.Add(uint64(len(encoded)))

	results := make([]submitResult, len(toCommit))
	for i, item := range toCommit {
		reply, applyErr := e.opts.StateMachine.Apply(item.lsn, item.op.payload)
		results[i] = submitResult{lsn: item.lsn, reply: reply, err: applyErr}
		if applyErr == nil {
			e.appliedLSN = item.lsn
			e.opsSinceCkpt++
			e.commandsApplied.Add(1)
			if item.op.requestID != "" {
				e.recordDedupLocked(item.op.requestID, dedupEntry{lsn: item.lsn, reply: append([]byte(nil), reply...)})
			}
		}
		item.op.done <- results[i]
	}
	for _, d := range dupInBatch {
		r := results[d.origIdx]
		d.op.done <- submitResult{lsn: r.lsn, reply: append([]byte(nil), r.reply...), err: r.err}
	}

	// Segment rollover check.
	if e.activeBytes >= e.opts.SegmentMaxBytes {
		_ = e.rolloverLocked(ctx)
	}
	// Auto-checkpoint check.
	if e.opts.CheckpointOps > 0 && e.opsSinceCkpt >= e.opts.CheckpointOps {
		_, _ = e.checkpointLocked(ctx)
	}
}

func (e *Engine) rolloverLocked(ctx context.Context) error {
	oldSeq := e.writer.SeqID()
	newW, err := e.openSegment(ctx, e.term, oldSeq, e.snapshotBlob, e.snapshotTier, e.snapshotLSN, e.appliedLSN)
	if err != nil {
		return err
	}
	nextFrame, _ := wal.Encode(wal.Frame{
		Kind:          wal.KindNextSeg,
		Term:          e.term,
		NextBlob:      newW.SeqID(),
		WrittenUnixMS: time.Now().UnixMilli(),
	})
	_, _ = e.writer.Append(ctx, nextFrame)
	_ = e.writer.Close(ctx)
	_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, oldSeq)

	pub := authority.RootRecord{
		Domain:       e.opts.Domain,
		Term:         e.term,
		HeadBlobID:   newW.SeqID(),
		SnapshotBlob: e.snapshotBlob,
		SnapshotTier: string(e.snapshotTier),
		SnapshotLSN:  e.snapshotLSN,
	}
	if err := e.opts.Authority.PublishRoot(ctx, pub); err != nil {
		_ = newW.Release(ctx)
		return err
	}
	e.writer = newW
	e.activeBlobs = append(e.activeBlobs, newW.SeqID())
	e.rollovers.Add(1)
	return nil
}

// Checkpoint snapshots the StateMachine into an immutable Blob (in Cold/EC pool if enabled),
// rolls to a clean WAL segment pointing to that checkpoint, and deletes superseded WAL & snapshot blobs.
func (e *Engine) Checkpoint(ctx context.Context) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, ErrClosed
	}
	return e.checkpointLocked(ctx)
}

func (e *Engine) checkpointLocked(ctx context.Context) (uint64, error) {
	snapData, err := e.opts.StateMachine.Snapshot()
	if err != nil {
		return 0, err
	}
	tier := storage.TierHot
	if e.opts.ColdCheckpoints && e.opts.Backend.HasColdTier() {
		tier = storage.TierCold
	}
	snapName := fmt.Sprintf("rsm-ckpt-%s-lsn%d-%d", e.opts.Domain, e.appliedLSN, time.Now().UnixNano())
	snapSeq, err := e.opts.Backend.PutImmutableBlob(ctx, tier, snapName, snapName, snapData)
	if err != nil {
		return 0, err
	}

	oldBlobs := append([]uint64(nil), e.activeBlobs...)
	oldSnap := e.snapshotBlob
	oldSnapTier := e.snapshotTier
	oldHead := e.writer.SeqID()

	newW, err := e.openSegment(ctx, e.term, 0, snapSeq, tier, e.appliedLSN, e.appliedLSN)
	if err != nil {
		_ = e.opts.Backend.DeleteBlob(ctx, tier, snapSeq)
		return 0, err
	}
	_ = e.writer.Close(ctx)
	_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, oldHead)

	pub := authority.RootRecord{
		Domain:       e.opts.Domain,
		Term:         e.term,
		HeadBlobID:   newW.SeqID(),
		SnapshotBlob: snapSeq,
		SnapshotTier: string(tier),
		SnapshotLSN:  e.appliedLSN,
	}
	if err := e.opts.Authority.PublishRoot(ctx, pub); err != nil {
		_ = newW.Release(ctx)
		_ = e.opts.Backend.DeleteBlob(ctx, tier, snapSeq)
		return 0, err
	}

	e.writer = newW
	e.snapshotBlob = snapSeq
	e.snapshotTier = tier
	e.snapshotLSN = e.appliedLSN
	e.opsSinceCkpt = 0
	e.activeBlobs = []uint64{newW.SeqID()}

	// Physically reclaim superseded WAL blobs & previous snapshot blob.
	for _, id := range oldBlobs {
		if id != 0 && id != newW.SeqID() {
			_ = e.opts.Backend.DeleteBlob(ctx, storage.TierHot, id)
		}
	}
	if oldSnap != 0 && oldSnap != snapSeq {
		if oldSnapTier == "" {
			oldSnapTier = storage.TierHot
		}
		_ = e.opts.Backend.DeleteBlob(ctx, oldSnapTier, oldSnap)
	}
	e.checkpoints.Add(1)
	return snapSeq, nil
}

// Stats returns a snapshot of engine throughput and durability counters.
func (e *Engine) Stats() EngineStats {
	return EngineStats{
		BatchesCommitted: e.batchesCommitted.Load(),
		CommandsApplied:  e.commandsApplied.Load(),
		DedupHits:        e.dedupHits.Load(),
		Rollovers:        e.rollovers.Load(),
		Checkpoints:      e.checkpoints.Load(),
		BytesAppended:    e.bytesAppended.Load(),
	}
}

// TierBlobToCold copies a finalized Hot Blob into the Cold/EC pool and returns the new cold SeqID.
func TierBlobToCold(ctx context.Context, backend storage.Backend, hotSeqID uint64, coldName string) (uint64, error) {
	if !backend.HasColdTier() {
		return 0, storage.ErrNoColdPool
	}
	data, err := backend.ReadBlob(ctx, storage.TierHot, hotSeqID)
	if err != nil {
		return 0, err
	}
	if coldName == "" {
		coldName = fmt.Sprintf("ec-tier-%d-%d", hotSeqID, time.Now().UnixNano())
	}
	return backend.PutImmutableBlob(ctx, storage.TierCold, coldName, coldName, data)
}

func (e *Engine) AppliedLSN() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.appliedLSN
}

func (e *Engine) Term() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.term
}

func (e *Engine) Close(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.stopCh)
	e.mu.Unlock()

	e.wg.Wait()

	e.mu.Lock()
	w := e.writer
	e.mu.Unlock()
	if w != nil {
		_ = w.Close(ctx)
		_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, w.SeqID())
	}
	return e.opts.Authority.StepDown(ctx)
}

// SimulateCrash abandons the active BlobWriter and authority without clean close,
// used in fault-injection tests to verify FStore FinalizeBlob + WAL tail recovery.
func (e *Engine) SimulateCrash() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	close(e.stopCh)
	e.mu.Unlock()
	e.wg.Wait()
	if e.writer != nil {
		_ = e.writer.Release(context.Background())
	}
	_ = e.opts.Authority.Close()
}
