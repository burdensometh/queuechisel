package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func qcDrainSpec(class policy.Class, units, effort int) work.Spec {
	return work.Spec{Class: class, Units: units, Effort: effort, Seed: 11}
}

// TestBeginDrainTerminalizesQueuedAndKeepsLeases checks the core split: jobs
// without a lease get an explicit canceled terminal state at drain entry,
// while granted leases stay alive and can still succeed before the deadline.
func TestBeginDrainTerminalizesQueuedAndKeepsLeases(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := qcDrainSpec(policy.Interactive, 1, 64)
	keys := []Key{{"studio", "active"}, {"studio", "queued-1"}, {"studio", "queued-2"}}
	for _, key := range keys {
		if _, err := s.Submit(key, spec); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, ok := s.Take(ctx, 1)
	if !ok {
		t.Fatal("expected one lease")
	}
	snap := s.Snapshot()
	if snap.Running != 1 || snap.Queued != 2 {
		t.Fatalf("counts before drain running=%d queued=%d", snap.Running, snap.Queued)
	}

	deadline := time.Now().Add(10 * time.Second)
	info, transitions, err := s.BeginDrain(deadline, 10000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if info.Phase != DrainGrace || info.QueuedCanceled != 2 || !info.Draining {
		t.Fatalf("begin info %+v", info)
	}
	if len(transitions) != 2 {
		t.Fatalf("transitions=%d", len(transitions))
	}

	for _, id := range []string{"queued-1", "queued-2"} {
		job, err := s.Job(Key{"studio", id})
		if err != nil {
			t.Fatal(err)
		}
		if job.State != Canceled || job.Reason != DrainReasonQueued || job.Ended == nil {
			t.Fatalf("queued job %s not explicitly canceled: %+v", id, job)
		}
	}

	// New work and new sessions are refused while the old lease is untouched.
	if _, err := s.Submit(Key{"studio", "new-after-drain"}, spec); err == nil {
		t.Fatal("submit accepted after drain")
	} else {
		var failure *Failure
		if !errors.As(err, &failure) || failure.Code != "draining" {
			t.Fatalf("expected draining fault, got %v", err)
		}
	}
	if _, ok := s.SessionRevision("studio"); ok {
		t.Fatal("new session revision reported available while draining")
	}
	if lease.Context.Err() != nil {
		t.Fatalf("active lease was canceled at drain entry: %v", lease.Context.Err())
	}

	// The granted lease completes normally inside the grace window and its
	// original result is settled as succeeded.
	if !s.Progress(lease, work.Progress{Units: spec.Units, Operations: uint64(spec.Units * spec.Effort)}) {
		t.Fatal("progress refused")
	}
	result, err := s.Finish(lease, nil, func() (Artifact, error) {
		return Artifact{Size: 40, SHA256: "deadbeef"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Job.State != Succeeded || result.Job.Artifact == nil || result.Job.Artifact.SHA256 != "deadbeef" {
		t.Fatalf("grace lease did not succeed: %+v", result.Job)
	}
	if idleErr := s.WaitIdle(context.Background()); idleErr != nil {
		t.Fatal(idleErr)
	}

	// BeginDrain is idempotent and reports the same state.
	again, againTransitions, err := s.BeginDrain(deadline, 10000, 0)
	if err != nil || len(againTransitions) != 0 || again.Phase != DrainGrace {
		t.Fatalf("idempotent begin %+v tx=%d err=%v", again, len(againTransitions), err)
	}
}

// TestExpireDrainCancelsActiveLeases verifies the deadline enforcement path
// and that a canceled lease never publishes.
func TestExpireDrainCancelsActiveLeases(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := qcDrainSpec(policy.Scan, 1, 32)
	key := Key{"archive", "slow"}
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, ok := s.Take(ctx, 2)
	if !ok {
		t.Fatal("no lease")
	}
	if _, _, err := s.BeginDrain(time.Now().Add(time.Second), 1000, 0); err != nil {
		t.Fatal(err)
	}
	info := s.ExpireDrain()
	if info.Phase != DrainFinalizing || info.ForcedCanceled != 1 {
		t.Fatalf("expire info %+v", info)
	}
	if !errors.Is(lease.Context.Err(), context.Canceled) {
		t.Fatalf("lease context not canceled: %v", lease.Context.Err())
	}
	job, err := s.Job(key)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != Canceling || job.Reason != DrainReasonDeadline {
		t.Fatalf("active job not marked canceling with deadline reason: %+v", job)
	}

	result, err := s.Finish(lease, context.Canceled, func() (Artifact, error) {
		t.Error("publish must not run for deadline-canceled lease")
		return Artifact{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Job.State != Canceled || result.Job.Reason != DrainReasonDeadline {
		t.Fatalf("deadline lease settled as %+v", result.Job)
	}
	complete := s.CompleteDrain()
	if complete.Phase != DrainComplete || complete.CompletedAt == nil || complete.Active != 0 {
		t.Fatalf("complete info %+v", complete)
	}
	status, ok := s.DrainStatus()
	if !ok || status.Phase != DrainComplete {
		t.Fatalf("status %+v ok=%v", status, ok)
	}
}

func TestBeginDrainValidatesDeadline(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.BeginDrain(time.Now().Add(-time.Second), -1000, 0); err == nil {
		t.Fatal("past deadline accepted")
	}
	if _, _, err := s.BeginDrain(time.Now().Add(time.Hour), 3600000, time.Hour); err == nil {
		t.Fatal("excessive linger accepted")
	}
}

// TestHardDrainEscalatesActiveDrain checks Node shutdown's Drain() when an
// online drain is already armed: it force-cancels remaining leases instead
// of returning nothing.
func TestHardDrainEscalatesActiveDrain(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := qcDrainSpec(policy.Interactive, 1, 64)
	if _, err := s.Submit(Key{"studio", "a"}, spec); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(Key{"studio", "b"}, spec); err != nil {
		t.Fatal(err)
	}
	lease, ok := s.Take(context.Background(), 1)
	if !ok {
		t.Fatal("no lease")
	}
	if _, _, err := s.BeginDrain(time.Now().Add(10*time.Second), 10000, 0); err != nil {
		t.Fatal(err)
	}
	transitions := s.Drain()
	if len(transitions) != 0 {
		t.Fatalf("no queued jobs expected, got %d transitions", len(transitions))
	}
	if !errors.Is(lease.Context.Err(), context.Canceled) {
		t.Fatal("hard Drain did not cancel the active lease")
	}
	result, err := s.Finish(lease, nil, func() (Artifact, error) {
		return Artifact{Size: 40, SHA256: "x"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Job.State != Canceled {
		t.Fatalf("escalated lease settled %s", result.Job.State)
	}
}
