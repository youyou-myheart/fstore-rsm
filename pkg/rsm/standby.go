package rsm

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/authority"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
	"github.com/youyou-myheart/fstore-rsm/pkg/wal"
)

// WritePrometheusMetrics writes Prometheus exposition metrics for this Engine domain.
func (e *Engine) WritePrometheusMetrics(w io.Writer) {
	st := e.Stats()
	dom := e.opts.Domain
	fmt.Fprintf(w, "rsm_batches_committed_total{domain=%q} %d\n", dom, st.BatchesCommitted)
	fmt.Fprintf(w, "rsm_commands_applied_total{domain=%q} %d\n", dom, st.CommandsApplied)
	fmt.Fprintf(w, "rsm_dedup_hits_total{domain=%q} %d\n", dom, st.DedupHits)
	fmt.Fprintf(w, "rsm_rollovers_total{domain=%q} %d\n", dom, st.Rollovers)
	fmt.Fprintf(w, "rsm_checkpoints_total{domain=%q} %d\n", dom, st.Checkpoints)
	fmt.Fprintf(w, "rsm_orphans_reclaimed_total{domain=%q} %d\n", dom, st.OrphansReclaimed)
	fmt.Fprintf(w, "rsm_bytes_appended_total{domain=%q} %d\n", dom, st.BytesAppended)
	fmt.Fprintf(w, "rsm_applied_lsn{domain=%q} %d\n", dom, e.AppliedLSN())
	fmt.Fprintf(w, "rsm_term{domain=%q} %d\n", dom, e.Term())
}

// StandbyOptions configures a continuous Warm Standby follower that tails the active Leader's
// WAL & Checkpoints in the background so failover promotion completes in milliseconds.
type StandbyOptions struct {
	Domain       string
	Backend      storage.Backend
	Authority    authority.Authority
	StateMachine StateMachine
	PollInterval time.Duration // default 200ms
}

// StandbyRunner continuously catches up a warm standby StateMachine without campaigning.
type StandbyRunner struct {
	opts StandbyOptions

	mu          sync.RWMutex
	appliedLSN  uint64
	lastHead    uint64
	lastSnap    uint64
	lastByteOff uint64
	lastSyncMS  int64
	stopped     bool

	syncCount atomic.Uint64
	deltaSync atomic.Uint64
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

func NewStandbyRunner(o StandbyOptions) *StandbyRunner {
	if o.PollInterval <= 0 {
		o.PollInterval = 200 * time.Millisecond
	}
	return &StandbyRunner{
		opts:   o,
		stopCh: make(chan struct{}),
	}
}

// SyncOnce pulls incremental WAL tail bytes (via ReadBlobRange when on the same head blob)
// or replays from a new snapshot/head segment when rolled over.
func (s *StandbyRunner) SyncOnce(ctx context.Context) (uint64, error) {
	rec, exists, err := s.opts.Authority.CurrentRoot(ctx, s.opts.Domain)
	if err != nil || !exists || rec.HeadBlobID == 0 {
		return s.AppliedLSN(), err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Fast incremental path: same head blob & same snapshot -> read only newly appended tail bytes!
	if rec.HeadBlobID == s.lastHead && rec.SnapshotBlob == s.lastSnap && s.lastHead != 0 {
		chunks, cerr := s.opts.Backend.ListBlobChunks(ctx, storage.TierHot, rec.HeadBlobID)
		if cerr == nil {
			var totalLen uint64
			for _, ch := range chunks {
				totalLen += ch.Length
			}
			if totalLen <= s.lastByteOff {
				s.lastSyncMS = time.Now().UnixMilli()
				return s.appliedLSN, nil
			}
			delta, rerr := s.opts.Backend.ReadBlobRange(ctx, storage.TierHot, rec.HeadBlobID, s.lastByteOff, totalLen-s.lastByteOff)
			if rerr == nil && len(delta) > 0 {
				frames, consumed, derr := wal.DecodeStream(delta)
				if derr == nil {
					for _, f := range frames {
						if f.Kind != wal.KindBatch {
							continue
						}
						for _, cmd := range f.Commands {
							if cmd.LSN <= s.appliedLSN {
								continue
							}
							if _, aerr := s.opts.StateMachine.Apply(cmd.LSN, cmd.Payload); aerr != nil {
								return s.appliedLSN, aerr
							}
							s.appliedLSN = cmd.LSN
						}
					}
					s.lastByteOff += uint64(consumed)
					s.lastSyncMS = time.Now().UnixMilli()
					s.syncCount.Add(1)
					s.deltaSync.Add(1)
					return s.appliedLSN, nil
				}
			}
		}
	}

	// Full catch-up path (initial sync or after segment rollover/checkpoint).
	tmp := &Engine{
		opts: Options{
			Domain:       s.opts.Domain,
			Backend:      s.opts.Backend,
			Authority:    s.opts.Authority,
			StateMachine: s.opts.StateMachine,
		},
		dedup: newDedupRing(256),
	}
	if err := tmp.recoverFromRoot(ctx, rec, false); err != nil {
		return s.appliedLSN, err
	}
	s.appliedLSN = tmp.appliedLSN
	s.lastHead = rec.HeadBlobID
	s.lastSnap = rec.SnapshotBlob
	if chunks, err := s.opts.Backend.ListBlobChunks(ctx, storage.TierHot, rec.HeadBlobID); err == nil {
		var total uint64
		for _, ch := range chunks {
			total += ch.Length
		}
		s.lastByteOff = total
	}
	s.lastSyncMS = time.Now().UnixMilli()
	s.syncCount.Add(1)
	return s.appliedLSN, nil
}

// Start launches the background warm-standby catch-up loop until Stop or ctx cancellation.
func (s *StandbyRunner) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(s.opts.PollInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-t.C:
				sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_, _ = s.SyncOnce(sctx)
				cancel()
			}
		}
	}()
}

func (s *StandbyRunner) Stop() {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		close(s.stopCh)
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// Promote stops standby tailing and promotes this node to active Leader Engine.
func (s *StandbyRunner) Promote(ctx context.Context, engOpts Options) (*Engine, error) {
	s.Stop()
	if engOpts.Domain == "" {
		engOpts.Domain = s.opts.Domain
	}
	if engOpts.Backend == nil {
		engOpts.Backend = s.opts.Backend
	}
	if engOpts.Authority == nil {
		engOpts.Authority = s.opts.Authority
	}
	if engOpts.StateMachine == nil {
		engOpts.StateMachine = s.opts.StateMachine
	}
	return Open(ctx, engOpts)
}

func (s *StandbyRunner) AppliedLSN() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.appliedLSN
}

func (s *StandbyRunner) DeltaSyncs() uint64 { return s.deltaSync.Load() }
func (s *StandbyRunner) SyncCount() uint64  { return s.syncCount.Load() }
