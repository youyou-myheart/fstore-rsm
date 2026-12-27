package rsm

import (
	"context"
	"encoding/binary"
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

const snapEnvelopeMagic = "RSM1"

// StateMachine is implemented by upper-layer systems (FStream, FTSDB, etc.).
// All callbacks are serialized by Engine; Snapshot must be deterministic for a given LSN.
type StateMachine interface {
	Apply(lsn uint64, payload []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(lsn uint64, snapshot []byte) error
}

// Options tunes Group Commit batching, segment rollover, non-blocking checkpointing,
// dedup persistence, fencing callbacks, and EC tiering.
type Options struct {
	Domain          string
	Backend         storage.Backend
	Authority       authority.Authority
	StateMachine    StateMachine
	MaxBatchOps     int
	MaxBatchBytes   int
	BatchLinger     time.Duration // 0 = greedy zero-linger coalescing (best latency + concurrent batching)
	SegmentMaxBytes uint64
	CheckpointOps   uint64 // auto-checkpoint asynchronously after N commands (0 = manual only)
	ColdCheckpoints bool   // store checkpoints in Cold/EC pool when available
	MaxDedupEntries int    // bounded dedup ring buffer size (default 65536)
	PersistDedupMax int    // max recent dedup entries persisted in snapshot envelope (default 4096)
	OnRoleChange    func(isLeader bool, term uint64, leaderAddr string)
}

// EngineStats exposes runtime throughput and durability counters.
type EngineStats struct {
	BatchesCommitted uint64
	CommandsApplied  uint64
	DedupHits        uint64
	Rollovers        uint64
	Checkpoints      uint64
	OrphansReclaimed uint64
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
	reqID string
	lsn   uint64
	reply []byte
}

// dedupRing is a bounded O(1) ring buffer for requestID idempotency without
// slice head-shift backing-array memory retention.
type dedupRing struct {
	cap   int
	ring  []string
	head  int
	count int
	byID  map[string]dedupEntry
}

func newDedupRing(capacity int) *dedupRing {
	if capacity <= 0 {
		capacity = 65536
	}
	return &dedupRing{
		cap:  capacity,
		ring: make([]string, capacity),
		byID: make(map[string]dedupEntry),
	}
}

func (r *dedupRing) get(id string) (dedupEntry, bool) {
	e, ok := r.byID[id]
	return e, ok
}

func (r *dedupRing) put(id string, lsn uint64, reply []byte) {
	if id == "" {
		return
	}
	cp := append([]byte(nil), reply...)
	if _, exists := r.byID[id]; exists {
		r.byID[id] = dedupEntry{reqID: id, lsn: lsn, reply: cp}
		return
	}
	if r.count == r.cap {
		evict := r.ring[r.head]
		delete(r.byID, evict)
		r.ring[r.head] = id
		r.head = (r.head + 1) % r.cap
	} else {
		idx := (r.head + r.count) % r.cap
		r.ring[idx] = id
		r.count++
	}
	r.byID[id] = dedupEntry{reqID: id, lsn: lsn, reply: cp}
}

func (r *dedupRing) recent(maxEntries int) []dedupEntry {
	if maxEntries <= 0 || r.count == 0 {
		return nil
	}
	n := r.count
	startOffset := 0
	if n > maxEntries {
		startOffset = n - maxEntries
		n = maxEntries
	}
	out := make([]dedupEntry, 0, n)
	for i := 0; i < n; i++ {
		id := r.ring[(r.head+startOffset+i)%r.cap]
		if e, ok := r.byID[id]; ok {
			out = append(out, e)
		}
	}
	return out
}

func encodeSnapshotEnvelope(dedupEntries []dedupEntry, smSnap []byte) []byte {
	// Format: "RSM1" (4B) | dedupCount (4B) | [reqIDLen(2B) reqID | lsn(8B) | replyLen(4B) reply]... | smSnapLen(4B) | smSnap
	size := 4 + 4 + 4 + len(smSnap)
	for _, d := range dedupEntries {
		size += 2 + len(d.reqID) + 8 + 4 + len(d.reply)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, snapEnvelopeMagic...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(dedupEntries)))
	for _, d := range dedupEntries {
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(d.reqID)))
		buf = append(buf, d.reqID...)
		buf = binary.LittleEndian.AppendUint64(buf, d.lsn)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(d.reply)))
		buf = append(buf, d.reply...)
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(smSnap)))
	buf = append(buf, smSnap...)
	return buf
}

func decodeSnapshotEnvelope(raw []byte) ([]dedupEntry, []byte) {
	if len(raw) < 12 || string(raw[:4]) != snapEnvelopeMagic {
		// Backward compatible with legacy raw state machine snapshots.
		return nil, raw
	}
	pos := 4
	n := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
	pos += 4
	entries := make([]dedupEntry, 0, n)
	for i := 0; i < n; i++ {
		if pos+2 > len(raw) {
			return nil, raw
		}
		idLen := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		if pos+idLen+12 > len(raw) {
			return nil, raw
		}
		id := string(raw[pos : pos+idLen])
		pos += idLen
		lsn := binary.LittleEndian.Uint64(raw[pos : pos+8])
		pos += 8
		repLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		pos += 4
		if pos+repLen > len(raw) {
			return nil, raw
		}
		rep := append([]byte(nil), raw[pos:pos+repLen]...)
		pos += repLen
		entries = append(entries, dedupEntry{reqID: id, lsn: lsn, reply: rep})
	}
	if pos+4 > len(raw) {
		return nil, raw
	}
	smLen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
	pos += 4
	if pos+smLen > len(raw) {
		return nil, raw
	}
	return entries, raw[pos : pos+smLen]
}

// Engine drives a replicated, group-committed, crash-recoverable StateMachine backed
// by FStore append-only Blob WAL segments and an Authority (KV CAS or native FHA).
type Engine struct {
	opts Options

	ckptMu sync.Mutex // serializes async checkpoints without blocking writes/reads

	mu             sync.RWMutex
	term           uint64
	appliedLSN     uint64
	opsSinceCkpt   uint64
	writer         storage.BlobWriter
	activeBytes    uint64
	activeBlobs    []uint64 // ordered chain of WAL blobs since last checkpoint
	snapshotBlob   uint64
	snapshotTier   storage.Tier
	snapshotLSN    uint64
	pendingDeletes []authority.BlobRef
	dedup          *dedupRing
	closed         bool

	submitCh chan *pendingOp
	ckptCh   chan struct{}
	stopCh   chan struct{}
	wg       sync.WaitGroup
	blobSeq  atomic.Uint64

	batchesCommitted atomic.Uint64
	commandsApplied  atomic.Uint64
	dedupHits        atomic.Uint64
	rollovers        atomic.Uint64
	checkpoints      atomic.Uint64
	orphansReclaimed atomic.Uint64
	bytesAppended    atomic.Uint64
}

// Open recovers state from the Authority root (if present), campaigns for leadership,
// opens a new active WAL segment, and starts the Group-Commit & Async-Checkpoint loops.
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
	if o.PersistDedupMax <= 0 {
		o.PersistDedupMax = 4096
	}

	e := &Engine{
		opts:     o,
		dedup:    newDedupRing(o.MaxDedupEntries),
		submitCh: make(chan *pendingOp, 1024),
		ckptCh:   make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
	}
	if err := e.becomeLeaderAndRecover(ctx); err != nil {
		return nil, err
	}
	e.wg.Add(2)
	go e.commitLoop()
	go e.checkpointLoop()
	return e, nil
}

// CatchUpStandby replays the latest Authority root into sm without campaigning for leadership,
// enabling warm read-only standbys and fast failover pre-warming.
func CatchUpStandby(ctx context.Context, domain string, backend storage.Backend, auth authority.Authority, sm StateMachine) (uint64, error) {
	rec, exists, err := auth.CurrentRoot(ctx, domain)
	if err != nil || !exists || rec.HeadBlobID == 0 {
		return 0, err
	}
	tmp := &Engine{
		opts: Options{
			Domain:       domain,
			Backend:      backend,
			Authority:    auth,
			StateMachine: sm,
		},
		dedup: newDedupRing(1024),
	}
	if err := tmp.recoverFromRoot(ctx, rec, false); err != nil {
		return 0, err
	}
	return tmp.appliedLSN, nil
}

// LeaderInfo queries the Authority for the current active leader record (useful for HTTP 307 redirects).
func (e *Engine) LeaderInfo(ctx context.Context) (authority.RootRecord, bool, error) {
	return e.opts.Authority.CurrentRoot(ctx, e.opts.Domain)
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
		if err := e.recoverFromRoot(ctx, rec, true); err != nil {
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
	if e.opts.OnRoleChange != nil {
		st := e.opts.Authority.Status(ctx)
		e.opts.OnRoleChange(true, term, st.Address)
	}
	return nil
}

func (e *Engine) recoverFromRoot(ctx context.Context, root authority.RootRecord, reclaimOrphans bool) error {
	// Reclaim any orphan blobs left behind if the previous leader crashed mid-GC.
	if reclaimOrphans && len(root.PendingDeletes) > 0 {
		for _, ref := range root.PendingDeletes {
			if ref.SeqID == 0 || ref.SeqID == root.HeadBlobID || ref.SeqID == root.SnapshotBlob {
				continue
			}
			tier := storage.Tier(ref.Tier)
			if tier == "" {
				tier = storage.TierHot
			}
			if err := e.opts.Backend.DeleteBlob(ctx, tier, ref.SeqID); err == nil {
				e.orphansReclaimed.Add(1)
			}
		}
	}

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
			}
			if snapBlob != 0 && (prev == 0 || frames[0].BaseLSN <= snapLSN) {
				break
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
		dedupEntries, smSnap := decodeSnapshotEnvelope(snapBytes)
		if err := e.opts.StateMachine.Restore(snapLSN, smSnap); err != nil {
			return fmt.Errorf("restore snapshot lsn=%d: %w", snapLSN, err)
		}
		for _, d := range dedupEntries {
			e.dedup.put(d.reqID, d.lsn, d.reply)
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
					e.dedup.put(cmd.RequestID, cmd.LSN, reply)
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
		if prev, ok := e.dedup.get(requestID); ok {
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

func (e *Engine) checkpointLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case <-e.ckptCh:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, _ = e.Checkpoint(ctx)
			cancel()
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

func (e *Engine) handleFencedError(ctx context.Context, term uint64, appendErr error) {
	if errors.Is(appendErr, storage.ErrConflict) || errors.Is(appendErr, storage.ErrClosed) || errors.Is(appendErr, storage.ErrLeaseExpired) {
		_ = e.opts.Authority.StepDown(ctx)
		if e.opts.OnRoleChange != nil {
			leaderAddr := ""
			if rec, ok, err := e.opts.Authority.CurrentRoot(ctx, e.opts.Domain); err == nil && ok {
				leaderAddr = rec.Address
			}
			go e.opts.OnRoleChange(false, term, leaderAddr)
		}
	}
}

func (e *Engine) processBatch(batch []*pendingOp) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		for _, op := range batch {
			op.done <- submitResult{err: ErrClosed}
		}
		return
	}

	if err := e.opts.Authority.VerifyLease(ctx, e.term); err != nil {
		e.mu.Unlock()
		for _, op := range batch {
			op.done <- submitResult{err: err}
		}
		return
	}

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
			if prev, ok := e.dedup.get(op.requestID); ok {
				e.dedupHits.Add(1)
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
		e.mu.Unlock()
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
		e.mu.Unlock()
		for _, item := range toCommit {
			item.op.done <- submitResult{err: err}
		}
		for _, d := range dupInBatch {
			d.op.done <- submitResult{err: err}
		}
		return
	}

	curTerm := e.term
	length, err := e.writer.Append(ctx, encoded)
	if err != nil {
		e.mu.Unlock()
		e.handleFencedError(ctx, curTerm, err)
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
				e.dedup.put(item.op.requestID, item.lsn, reply)
			}
		}
		item.op.done <- results[i]
	}
	for _, d := range dupInBatch {
		r := results[d.origIdx]
		d.op.done <- submitResult{lsn: r.lsn, reply: append([]byte(nil), r.reply...), err: r.err}
	}

	if e.activeBytes >= e.opts.SegmentMaxBytes {
		_ = e.rolloverLocked(ctx)
	}
	needCkpt := e.opts.CheckpointOps > 0 && e.opsSinceCkpt >= e.opts.CheckpointOps
	e.mu.Unlock()

	// Trigger background non-blocking checkpoint outside the write lock!
	if needCkpt {
		select {
		case e.ckptCh <- struct{}{}:
		default:
		}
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
		Domain:         e.opts.Domain,
		Term:           e.term,
		HeadBlobID:     newW.SeqID(),
		SnapshotBlob:   e.snapshotBlob,
		SnapshotTier:   string(e.snapshotTier),
		SnapshotLSN:    e.snapshotLSN,
		PendingDeletes: e.pendingDeletes,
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

// Checkpoint snapshots the StateMachine & recent Dedup ring into an immutable Blob
// (in Cold/EC pool if enabled) WITHOUT holding e.mu during the network upload or GC deletion.
// Concurrent Submit() and Read() continue uninterrupted while the snapshot blob is uploaded.
func (e *Engine) Checkpoint(ctx context.Context) (uint64, error) {
	e.ckptMu.Lock()
	defer e.ckptMu.Unlock()

	// Phase 1: Brief lock to capture consistent StateMachine snapshot + Dedup entries at snapLSN.
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrClosed
	}
	startTerm := e.term
	snapLSN := e.appliedLSN
	smData, err := e.opts.StateMachine.Snapshot()
	if err != nil {
		e.mu.Unlock()
		return 0, err
	}
	dedupEntries := e.dedup.recent(e.opts.PersistDedupMax)
	blobsAtStart := append([]uint64(nil), e.activeBlobs...)
	oldSnap := e.snapshotBlob
	oldSnapTier := e.snapshotTier
	e.mu.Unlock()

	// Phase 2: Lock-free encoding & FStore Hot/Cold EC Blob upload (no write/read STW!).
	envelope := encodeSnapshotEnvelope(dedupEntries, smData)
	tier := storage.TierHot
	if e.opts.ColdCheckpoints && e.opts.Backend.HasColdTier() {
		tier = storage.TierCold
	}
	snapName := fmt.Sprintf("rsm-ckpt-%s-lsn%d-%d", e.opts.Domain, snapLSN, time.Now().UnixNano())
	snapSeq, err := e.opts.Backend.PutImmutableBlob(ctx, tier, snapName, snapName, envelope)
	if err != nil {
		return 0, err
	}

	// Phase 3: Brief lock to atomically rotate WAL head & publish new RootRecord with PendingDeletes.
	e.mu.Lock()
	if e.closed || e.term != startTerm {
		e.mu.Unlock()
		_ = e.opts.Backend.DeleteBlob(ctx, tier, snapSeq)
		return 0, ErrClosed
	}

	// Determine which WAL segments are strictly superseded by snapLSN.
	// If concurrent writes advanced appliedLSN > snapLSN during Phase 2, keep the segment(s)
	// that contain LSN > snapLSN linked via prevBlob so recovery replays them cleanly!
	var prevBlob uint64
	var toDelete []authority.BlobRef
	var retained []uint64
	if e.appliedLSN == snapLSN {
		prevBlob = 0
		for _, id := range e.activeBlobs {
			if id != 0 {
				toDelete = append(toDelete, authority.BlobRef{Tier: string(storage.TierHot), SeqID: id})
			}
		}
	} else {
		// Keep blobs starting from the active blob that was open at Phase 1 start.
		keepFrom := uint64(0)
		if len(blobsAtStart) > 0 {
			keepFrom = blobsAtStart[len(blobsAtStart)-1]
		}
		keeping := false
		for _, id := range e.activeBlobs {
			if id == keepFrom {
				keeping = true
			}
			if keeping {
				retained = append(retained, id)
			} else if id != 0 {
				toDelete = append(toDelete, authority.BlobRef{Tier: string(storage.TierHot), SeqID: id})
			}
		}
		prevBlob = e.writer.SeqID()
	}

	if oldSnap != 0 && oldSnap != snapSeq {
		ot := oldSnapTier
		if ot == "" {
			ot = storage.TierHot
		}
		toDelete = append(toDelete, authority.BlobRef{Tier: string(ot), SeqID: oldSnap})
	}

	oldHead := e.writer.SeqID()
	newW, err := e.openSegment(ctx, e.term, prevBlob, snapSeq, tier, snapLSN, e.appliedLSN)
	if err != nil {
		e.mu.Unlock()
		_ = e.opts.Backend.DeleteBlob(ctx, tier, snapSeq)
		return 0, err
	}
	_ = e.writer.Close(ctx)
	_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, oldHead)

	pending := append(append([]authority.BlobRef(nil), e.pendingDeletes...), toDelete...)
	pub := authority.RootRecord{
		Domain:         e.opts.Domain,
		Term:           e.term,
		HeadBlobID:     newW.SeqID(),
		SnapshotBlob:   snapSeq,
		SnapshotTier:   string(tier),
		SnapshotLSN:    snapLSN,
		PendingDeletes: pending,
	}
	if err := e.opts.Authority.PublishRoot(ctx, pub); err != nil {
		e.mu.Unlock()
		_ = newW.Release(ctx)
		_ = e.opts.Backend.DeleteBlob(ctx, tier, snapSeq)
		return 0, err
	}

	e.writer = newW
	e.snapshotBlob = snapSeq
	e.snapshotTier = tier
	e.snapshotLSN = snapLSN
	if e.appliedLSN >= snapLSN {
		e.opsSinceCkpt = e.appliedLSN - snapLSN
	} else {
		e.opsSinceCkpt = 0
	}
	e.activeBlobs = append(retained, newW.SeqID())
	e.pendingDeletes = nil
	e.mu.Unlock()

	// Phase 4: Lock-free physical reclamation of superseded WAL & snapshot blobs.
	var stillPending []authority.BlobRef
	for _, ref := range pending {
		if ref.SeqID == 0 || ref.SeqID == newW.SeqID() || ref.SeqID == snapSeq {
			continue
		}
		t := storage.Tier(ref.Tier)
		if t == "" {
			t = storage.TierHot
		}
		if err := e.opts.Backend.DeleteBlob(ctx, t, ref.SeqID); err != nil && !errors.Is(err, storage.ErrNotFound) {
			stillPending = append(stillPending, ref)
		}
	}
	if len(stillPending) > 0 {
		e.mu.Lock()
		e.pendingDeletes = append(e.pendingDeletes, stillPending...)
		e.mu.Unlock()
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
		OrphansReclaimed: e.orphansReclaimed.Load(),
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
	// Wait for any in-flight manual Checkpoint to finish before closing writer.
	e.ckptMu.Lock()
	e.mu.Lock()
	w := e.writer
	e.mu.Unlock()
	if w != nil {
		_ = w.Close(ctx)
		_, _ = e.opts.Backend.FinalizeBlob(ctx, storage.TierHot, w.SeqID())
	}
	e.ckptMu.Unlock()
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
	e.ckptMu.Lock()
	if e.writer != nil {
		_ = e.writer.Release(context.Background())
	}
	e.ckptMu.Unlock()
	_ = e.opts.Authority.Close()
}
