package queue

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func transientFailure(attempt int) error {
	return fmt.Errorf("read render input unit 0: %w: input/output error", work.ErrTransientInput)
}

func TestTransientFailureRequeuesUnderSameIdentity(t *testing.T) {
	var kinds []string
	s, err := New(policy.Default(), nil, func(kind string, _ time.Time, _ Job) { kinds = append(kinds, kind) })
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Render, Units: 2, Effort: 256, Seed: 9}
	key := Key{"studio", "frame-7"}
	receipt, err := s.Submit(key, spec)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, ok := s.Take(ctx, 1)
	if !ok {
		t.Fatal("no lease")
	}
	if lease.Serial != receipt.Job.Serial {
		t.Fatalf("serial changed: %d vs %d", lease.Serial, receipt.Job.Serial)
	}
	// First attempt fails with a transient input read error.
	transition, err := s.Finish(lease, transientFailure(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if transition.Job.State != Retrying || transition.Job.Serial != receipt.Job.Serial {
		t.Fatalf("retry transition %+v", transition.Job)
	}
	if transition.Job.Retries != 1 || transition.Job.Attempts != 1 || transition.Job.Artifact != nil {
		t.Fatalf("retry counters %+v", transition.Job)
	}
	if transition.Job.LastError == "" || transition.Job.Error != "" {
		t.Fatalf("error fields after retry: %+v", transition.Job)
	}
	// Slot released: nothing running, the job is back in a waiting lane.
	snapshot := s.Snapshot()
	if snapshot.Running != 0 || snapshot.Queued != 1 {
		t.Fatalf("snapshot after retry: running=%d queued=%d", snapshot.Running, snapshot.Queued)
	}
	var studio TenantView
	for _, tenantView := range snapshot.Tenants {
		if tenantView.Name == "studio" {
			studio = tenantView
		}
	}
	var renderLane LaneView
	for _, laneView := range studio.Lanes {
		if laneView.Class == policy.Render {
			renderLane = laneView
		}
	}
	if renderLane.Queued != 1 || renderLane.Head == nil || renderLane.Head.ID != key.ID {
		t.Fatalf("render lane should hold the retrying job: %+v", renderLane)
	}
	// Still reachable under the original ID and not terminal.
	seen, err := s.Job(key)
	if err != nil || seen.State != Retrying || seen.Serial != receipt.Job.Serial {
		t.Fatalf("lookup after retry: %+v %v", seen, err)
	}
	// Second lease carries the same serial; this attempt succeeds.
	next, ok := s.Take(ctx, 2)
	if !ok {
		t.Fatal("no retry lease")
	}
	if next.Serial != receipt.Job.Serial || next.Key != key {
		t.Fatalf("retry lease identity changed: %+v", next)
	}
	if !s.Progress(next, work.Progress{Units: 2, Operations: 2, ReadBytes: 512, WroteBytes: 512}) {
		t.Fatal("progress refused")
	}
	done, err := s.Finish(next, nil, func() (Artifact, error) {
		return Artifact{Size: 584, SHA256: "receipt"}, nil
	})
	if err != nil || done.Job.State != Succeeded {
		t.Fatalf("finish after retry: %+v %v", done, err)
	}
	if done.Job.Attempts != 2 || done.Job.Retries != 1 || done.Job.Artifact == nil {
		t.Fatalf("final counters: %+v", done.Job)
	}
	if done.Job.Started == nil || done.Job.Ended == nil {
		t.Fatal("final job should carry fresh timing")
	}
	want := []string{"accepted", "started", "retry", "started", "finished"}
	if len(kinds) != len(want) {
		t.Fatalf("events %v", kinds)
	}
	for i, kind := range want {
		if kinds[i] != kind {
			t.Fatalf("event %d = %s, want %s (all: %v)", i, kinds[i], kind, kinds)
		}
	}
}

func TestRetryBudgetExhaustionIsTerminalFailure(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 3}
	key := Key{"studio", "frame-x"}
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var serial uint64
	for attempt := 1; attempt <= MaxRetries; attempt++ {
		lease, ok := s.Take(ctx, attempt)
		if !ok {
			t.Fatal("no lease")
		}
		serial = lease.Serial
		transition, err := s.Finish(lease, transientFailure(attempt), nil)
		if err != nil {
			t.Fatal(err)
		}
		if transition.Job.State != Retrying || transition.Job.Retries != attempt {
			t.Fatalf("attempt %d: %+v", attempt, transition.Job)
		}
	}
	// Attempt MaxRetries+1 is the last allowed execution; another transient
	// failure must settle as a terminal failure, never another retry.
	last, ok := s.Take(ctx, 9)
	if !ok {
		t.Fatal("no final lease")
	}
	if last.Serial != serial {
		t.Fatalf("serial changed across retries: %d", last.Serial)
	}
	terminal, err := s.Finish(last, transientFailure(MaxRetries+1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if terminal.Job.State != Failed || !terminal.Job.State.Terminal() {
		t.Fatalf("expected terminal failure, got %+v", terminal.Job)
	}
	if terminal.Job.Retries != MaxRetries || terminal.Job.Attempts != MaxRetries+1 {
		t.Fatalf("counters: %+v", terminal.Job)
	}
	if terminal.Job.Artifact != nil || terminal.Job.Error == "" {
		t.Fatalf("terminal failure must not publish: %+v", terminal.Job)
	}
	// A later duplicate submit only returns the stored terminal receipt.
	again, err := s.Submit(key, spec)
	if err != nil || !again.Duplicate || again.Job.State != Failed || again.Job.Serial != serial {
		t.Fatalf("resubmit after exhaustion: %+v %v", again, err)
	}
	// A publish closure handed to a terminal finish must never be invoked.
	if _, err := s.Finish(last, nil, func() (Artifact, error) {
		t.Fatal("stale lease finished twice")
		return Artifact{}, nil
	}); err == nil {
		t.Fatal("stale lease was accepted again")
	}
}

func TestCancelWhileRetryingIsTerminal(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 4}
	key := Key{"studio", "frame-c"}
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, _ := s.Take(ctx, 1)
	if _, err := s.Finish(lease, transientFailure(1), nil); err != nil {
		t.Fatal(err)
	}
	update, err := s.Cancel(key)
	if err != nil || update.Job.State != Canceled || !update.Job.State.Terminal() {
		t.Fatalf("cancel retrying: %+v %v", update, err)
	}
	if s.Snapshot().Queued != 0 || s.Snapshot().Running != 0 {
		t.Fatal("canceled retry still occupies a lane")
	}
	empty, emptyCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer emptyCancel()
	if _, ok := s.Take(empty, 2); ok {
		t.Fatal("a canceled retry was dispatched again")
	}
	// Resubmitting the same ID returns the canceled terminal receipt.
	again, err := s.Submit(key, spec)
	if err != nil || !again.Duplicate || again.Job.State != Canceled {
		t.Fatalf("resubmit canceled: %+v %v", again, err)
	}
}

func TestNonTransientErrorsDoNotRetry(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// A non-transient render failure settles immediately.
	renderSpec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 5}
	renderKey := Key{"studio", "frame-bad"}
	if _, err := s.Submit(renderKey, renderSpec); err != nil {
		t.Fatal(err)
	}
	lease, _ := s.Take(ctx, 1)
	terminal, err := s.Finish(lease, errors.New("stage write failed"), nil)
	if err != nil || terminal.Job.State != Failed || terminal.Job.Retries != 0 {
		t.Fatalf("plain failure: %+v %v", terminal, err)
	}

	// A transient-marked error on a non-render class is not retryable.
	scanSpec := work.Spec{Class: policy.Scan, Units: 1, Effort: 32, Seed: 6}
	scanKey := Key{"archive", "scan-1"}
	if _, err := s.Submit(scanKey, scanSpec); err != nil {
		t.Fatal(err)
	}
	scanLease, _ := s.Take(ctx, 2)
	scanEnd, err := s.Finish(scanLease, fmt.Errorf("%w: odd", work.ErrTransientInput), nil)
	if err != nil || scanEnd.Job.State != Failed || scanEnd.Job.Retries != 0 {
		t.Fatalf("scan transient mark: %+v %v", scanEnd, err)
	}

	if s.Snapshot().Queued != 0 {
		t.Fatal("non-retryable jobs must not re-enter a waiting lane")
	}
}

func TestCancelDuringAttemptBeatsTransientRetry(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 8}
	key := Key{"studio", "frame-cancel"}
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, _ := s.Take(ctx, 1)
	if _, err := s.Cancel(key); err != nil {
		t.Fatal(err)
	}
	// Even with a transient read error, cancellation wins and is terminal.
	end, err := s.Finish(lease, transientFailure(1), nil)
	if err != nil || end.Job.State != Canceled || end.Job.Retries != 0 {
		t.Fatalf("cancel vs transient: %+v %v", end, err)
	}
	if s.Snapshot().Queued != 0 {
		t.Fatal("canceled job was requeued")
	}
}

func TestRetryingReleasesCapacityForOtherTenant(t *testing.T) {
	cfg := policy.Default()
	cfg.Parallel = 1
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	renderKey := Key{"studio", "frame-lane"}
	renderSpec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 14}
	if _, err := s.Submit(renderKey, renderSpec); err != nil {
		t.Fatal(err)
	}
	lease, _ := s.Take(ctx, 1)
	if _, err := s.Finish(lease, transientFailure(1), nil); err != nil {
		t.Fatal(err)
	}
	// The only execution slot is back; another tenant's queued work is eligible.
	if snap := s.Snapshot(); snap.Running != 0 || snap.Queued != 1 {
		t.Fatalf("slot not released after retry: %+v", snap)
	}
	scanKey := Key{"archive", "scan-lane"}
	scanSpec := work.Spec{Class: policy.Scan, Units: 1, Effort: 16, Seed: 15}
	if _, err := s.Submit(scanKey, scanSpec); err != nil {
		t.Fatal(err)
	}
	granted, ok := s.Take(ctx, 2)
	if !ok {
		t.Fatal("no lease granted after the render released its slot")
	}
	// Both waiting jobs are eligible; the scheduler picks one and the other
	// remains queued. The granted lease must carry a valid waiting identity.
	if granted.Key != renderKey && granted.Key != scanKey {
		t.Fatalf("unexpected lease identity: %+v", granted)
	}
	if snap := s.Snapshot(); snap.Running != 1 || snap.Queued != 1 {
		t.Fatalf("capacity accounting after grant: %+v", snap)
	}
}

func TestRetryingJobKeepsSerialAcrossRequeue(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 16}
	key := Key{"studio", "frame-serial"}
	receipt, err := s.Submit(key, spec)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for attempt := 1; attempt <= MaxRetries; attempt++ {
		lease, _ := s.Take(ctx, attempt)
		if lease.Serial != receipt.Job.Serial {
			t.Fatalf("attempt %d serial changed to %d", attempt, lease.Serial)
		}
		if _, err := s.Finish(lease, transientFailure(attempt), nil); err != nil {
			t.Fatal(err)
		}
	}
	job, err := s.Job(key)
	if err != nil {
		t.Fatal(err)
	}
	if job.Serial != receipt.Job.Serial || job.State != Retrying || job.Retries != MaxRetries {
		t.Fatalf("retrying identity: %+v", job)
	}
}
