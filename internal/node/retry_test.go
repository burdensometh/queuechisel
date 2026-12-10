package node

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

// controlledSource returns an immediate transient read error while in outage
// mode and deterministic healthy bytes after restore().
type controlledSource struct {
	mu     sync.Mutex
	size   int64
	outage bool
}

func newControlledSource(size int64) *controlledSource {
	return &controlledSource{size: size, outage: true}
}

func (c *controlledSource) Size() int64 { return c.size }

func (c *controlledSource) ReadAt(p []byte, off int64) (int, error) {
	c.mu.Lock()
	outage := c.outage
	c.mu.Unlock()
	if outage {
		return 0, io.ErrClosedPipe
	}
	for i := range p {
		p[i] = byte(int64(i) + off)
	}
	return len(p), nil
}

func (c *controlledSource) restore() {
	c.mu.Lock()
	c.outage = false
	c.mu.Unlock()
}

// attemptGate lets a test pause worker dispatch: the first Take is allowed,
// driving the initial attempt; later Takes block until release(), so a
// transiently failed job stays observable in the retrying waiting state.
type attemptGate struct {
	mu      sync.Mutex
	allowed int
	gate    chan struct{}
	once    sync.Once
}

func newAttemptGate(initialAllows int) *attemptGate {
	return &attemptGate{allowed: initialAllows, gate: make(chan struct{})}
}

func (g *attemptGate) wait() {
	g.mu.Lock()
	if g.allowed > 0 {
		g.allowed--
		g.mu.Unlock()
		return
	}
	gate := g.gate
	g.mu.Unlock()
	<-gate
}

func (g *attemptGate) release() {
	g.once.Do(func() { close(g.gate) })
}

// stateWatcher consumes scheduler transition callbacks for deterministic waits.
type stateWatcher struct {
	mu     sync.Mutex
	states []queue.State
	cond   chan struct{}
}

func newStateWatcher() *stateWatcher {
	return &stateWatcher{cond: make(chan struct{}, 256)}
}

func (w *stateWatcher) record(_ string, _ time.Time, job queue.Job) {
	w.mu.Lock()
	w.states = append(w.states, job.State)
	w.mu.Unlock()
	select {
	case w.cond <- struct{}{}:
	default:
	}
}

func (w *stateWatcher) waitFor(t *testing.T, want queue.State) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		w.mu.Lock()
		for _, state := range w.states {
			if state == want {
				w.mu.Unlock()
				return
			}
		}
		w.mu.Unlock()
		select {
		case <-deadline.C:
			w.mu.Lock()
			t.Fatalf("timed out waiting for %s, observed %v", want, w.states)
		case <-w.cond:
		}
	}
}

func newTestNode(t *testing.T, source work.Source, policyCfg policy.Config) (*Node, *stateWatcher) {
	t.Helper()
	cfg := Defaults()
	cfg.Data = t.TempDir()

	store, err := artifact.New(cfg.Data, cfg.Quota)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	watcher := newStateWatcher()
	scheduler, err := queue.New(policyCfg, time.Now, watcher.record)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	n := &Node{
		instance: "test-instance", pid: 1, store: store, queue: scheduler,
		engine: work.New(source), ctx: ctx, cancel: cancel,
		done: make(chan struct{}), failures: make(chan error, 2),
	}
	return n, watcher
}

// startWorker runs one background worker governed by the optional gate.
func startWorker(n *Node, gate *attemptGate) {
	if gate != nil {
		n.attemptGate = gate.wait
	}
	n.workers.Add(1)
	go n.worker(1)
}

func waitTerminal(t *testing.T, n *Node, key queue.Key) queue.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	job, err := n.Await(ctx, key)
	if err != nil {
		t.Fatalf("await terminal: %v", err)
	}
	return job
}

func TestRenderRetriesThenPublishesSingleArtifact(t *testing.T) {
	source := newControlledSource(4 << 10)
	gate := newAttemptGate(1) // only the initial attempt runs before the gate closes
	n, watcher := newTestNode(t, source, policy.Default())
	startWorker(n, gate)

	spec := work.Spec{Class: policy.Render, Units: 4, Effort: 256, Seed: 21}
	key := queue.Key{Tenant: "studio", ID: "frame-1"}
	receipt, err := n.Submit(key, spec)
	if err != nil {
		t.Fatal(err)
	}

	// The transient read failure parks the job in a non-terminal retrying state.
	watcher.waitFor(t, queue.Retrying)
	parked, err := n.Job(key)
	if err != nil {
		t.Fatal(err)
	}
	if parked.State != queue.Retrying || parked.Serial != receipt.Job.Serial {
		t.Fatalf("parked job: %+v", parked)
	}
	if parked.Retries != 1 || parked.Attempts != 1 || parked.Artifact != nil {
		t.Fatalf("retry counters: %+v", parked)
	}
	if parked.Error != "" || parked.LastError == "" {
		t.Fatalf("retrying error fields: %+v", parked)
	}
	// A failed staging must never be downloadable while waiting to retry.
	if file, _, err := n.OpenArtifact(key); err == nil {
		file.Close()
		t.Fatal("a failed staging became downloadable")
	}
	if usage := n.store.Usage(); usage.Published != 0 || usage.Pending != 0 {
		t.Fatalf("nothing may remain staged after a failure: %+v", usage)
	}
	// It holds no execution slot and sits in a waiting lane.
	if snap := n.queue.Snapshot(); len(snap.Active) != 0 || snap.Queued != 1 {
		t.Fatalf("slot not released: %+v", snap)
	}

	// Input recovers and dispatch resumes: exactly one artifact is published.
	source.restore()
	gate.release()
	final := waitTerminal(t, n, key)
	if final.State != queue.Succeeded || final.Serial != receipt.Job.Serial {
		t.Fatalf("final job: %+v", final)
	}
	if final.Retries != 1 || final.Attempts != 2 {
		t.Fatalf("attempt counters: %+v", final)
	}
	if final.Artifact == nil || final.Artifact.Size != artifact.ExpectedSize(spec) {
		t.Fatalf("artifact receipt: %+v", final.Artifact)
	}
	file, recorded, err := n.OpenArtifact(key)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if recorded.SHA256 != final.Artifact.SHA256 {
		t.Fatal("download checksum disagrees with receipt")
	}
	if usage := n.store.Usage(); usage.Published != 1 || usage.Pending != 0 {
		t.Fatalf("exactly one clean publication expected: %+v", usage)
	}
}

func TestRenderRetryExhaustionEndsTerminalWithoutPublication(t *testing.T) {
	// No gate: with the outage persistent, every allowed attempt is consumed.
	source := newControlledSource(4 << 10)
	n, _ := newTestNode(t, source, policy.Default())
	startWorker(n, nil)

	spec := work.Spec{Class: policy.Render, Units: 2, Effort: 256, Seed: 22}
	key := queue.Key{Tenant: "studio", ID: "frame-2"}
	receipt, err := n.Submit(key, spec)
	if err != nil {
		t.Fatal(err)
	}
	final := waitTerminal(t, n, key)
	if final.State != queue.Failed || !final.State.Terminal() {
		t.Fatalf("expected terminal failure: %+v", final)
	}
	if final.Serial != receipt.Job.Serial || final.Retries != queue.MaxRetries ||
		final.Attempts != queue.MaxRetries+1 || final.Artifact != nil {
		t.Fatalf("exhausted job: %+v", final)
	}
	if final.Error == "" {
		t.Fatalf("terminal failure needs an explicit reason: %+v", final)
	}
	if _, _, err := n.OpenArtifact(key); !errors.Is(err, artifact.ErrMissing) {
		t.Fatalf("no artifact after exhaustion, got %v", err)
	}
	if usage := n.store.Usage(); usage.Published != 0 || usage.Pending != 0 {
		t.Fatalf("store should be clean: %+v", usage)
	}

	// Recovery afterwards changes nothing: the terminal failure is sticky.
	source.restore()
	time.Sleep(20 * time.Millisecond)
	again, err := n.Job(key)
	if err != nil || again.State != queue.Failed || again.Artifact != nil {
		t.Fatalf("terminal failure was not sticky: %+v %v", again, err)
	}
	dup, err := n.Submit(key, spec)
	if err != nil || !dup.Duplicate || dup.Job.State != queue.Failed || dup.Job.Serial != receipt.Job.Serial {
		t.Fatalf("resubmit after exhaustion: %+v %v", dup, err)
	}
}

func TestOtherTenantRunsWhileJobWaitsForRetry(t *testing.T) {
	source := newControlledSource(4 << 10)
	// The gate admits the first render attempt, then blocks all background
	// dispatch so the failed render stays parked in the retrying state.
	gate := newAttemptGate(1)
	cfg := policy.Default()
	cfg.Parallel = 2
	n, watcher := newTestNode(t, source, cfg)
	n.attemptGate = gate.wait
	n.workers.Add(2)
	go n.worker(1)
	go n.worker(2)

	renderSpec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 23}
	renderKey := queue.Key{Tenant: "studio", ID: "frame-3"}
	if _, err := n.Submit(renderKey, renderSpec); err != nil {
		t.Fatal(err)
	}
	watcher.waitFor(t, queue.Retrying)

	// The parked render holds no execution slot: capacity is available for
	// another tenant while it waits for the input to recover.
	snap := n.queue.Snapshot()
	if len(snap.Active) != 0 || snap.Running != 0 || snap.Queued != 1 {
		t.Fatalf("retrying job did not release its slot: %+v", snap)
	}

	// An unrelated tenant's job is admitted into the freed capacity while the
	// render is parked; node capacity stays at zero running leases.
	scanSpec := work.Spec{Class: policy.Scan, Units: 1, Effort: 16, Seed: 24}
	scanKey := queue.Key{Tenant: "archive", ID: "scan-9"}
	if _, err := n.Submit(scanKey, scanSpec); err != nil {
		t.Fatal(err)
	}
	if snap := n.queue.Snapshot(); snap.Queued != 2 || snap.Running != 0 {
		t.Fatalf("other tenant's job was not admitted while render retries: %+v", snap)
	}

	// Recover the input and release dispatch; both jobs run and the render
	// completes exactly once under its original identifier.
	source.restore()
	gate.release()
	scanJob := waitTerminal(t, n, scanKey)
	if scanJob.State != queue.Succeeded {
		t.Fatalf("other tenant job did not complete on the freed capacity: %+v", scanJob)
	}
	renderJob := waitTerminal(t, n, renderKey)
	if renderJob.State != queue.Succeeded || renderJob.Retries != 1 || renderJob.Artifact == nil {
		t.Fatalf("render final: %+v", renderJob)
	}
}

func TestCancelWhileRetryingIsTerminalAndNotRepublished(t *testing.T) {
	source := newControlledSource(4 << 10)
	gate := newAttemptGate(1)
	n, watcher := newTestNode(t, source, policy.Default())
	startWorker(n, gate)

	spec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 25}
	key := queue.Key{Tenant: "studio", ID: "frame-4"}
	if _, err := n.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	watcher.waitFor(t, queue.Retrying)

	canceled, err := n.Cancel(key)
	if err != nil || canceled.State != queue.Canceled || !canceled.State.Terminal() {
		t.Fatalf("cancel retrying: %+v %v", canceled, err)
	}
	if _, _, err := n.OpenArtifact(key); !errors.Is(err, artifact.ErrMissing) {
		t.Fatalf("canceled retry must not publish: %v", err)
	}
	if snap := n.queue.Snapshot(); snap.Queued != 0 || snap.Running != 0 {
		t.Fatalf("canceled job still occupies a lane: %+v", snap)
	}
	// Releasing the gate and restoring the input must not resurrect it.
	gate.release()
	source.restore()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, ok := n.queue.Take(ctx, 1); ok {
		t.Fatal("a canceled retry was dispatched again")
	}
	again, err := n.Job(key)
	if err != nil || again.State != queue.Canceled || again.Artifact != nil {
		t.Fatalf("canceled job resurfaced: %+v %v", again, err)
	}
}
