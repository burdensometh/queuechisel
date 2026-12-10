package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func qcMustTakeLease(t *testing.T, s *Scheduler, ctx context.Context, worker int) Lease {
	t.Helper()
	lease, ok := s.Take(ctx, worker)
	if !ok {
		t.Fatal("expected a lease")
	}
	return lease
}

func qcCompleteLease(t *testing.T, s *Scheduler, lease Lease, spec work.Spec) {
	t.Helper()
	if !s.Progress(lease, work.Progress{Units: spec.Units, Operations: uint64(spec.Units) * uint64(spec.Effort)}) {
		t.Fatal("valid progress refused")
	}
	result, err := s.Finish(lease, nil, func() (Artifact, error) {
		return Artifact{Size: 64, SHA256: "gen-artifact"}, nil
	})
	if err != nil || result.Job.State != Succeeded {
		t.Fatalf("finish: %+v err=%v", result, err)
	}
}

func qcFaultCode(err error) string {
	var f *Failure
	if errors.As(err, &f) {
		return f.Code
	}
	return ""
}

// TestQCReplacementFencesGenerations exercises the core online-swap
// contract: removing a busy tenant retires its generation, re-adding the name
// opens a fresh namespace, old sessions keep their reads/waits but new IDs are
// rejected, and same IDs in the new generation are isolated.
func TestQCReplacementFencesGenerations(t *testing.T) {
	cfg := policy.Default()
	cfg.Parallel = 2
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	specOld := work.Spec{Class: policy.Interactive, Units: 1, Effort: 16, Seed: 1}
	specNew := work.Spec{Class: policy.Scan, Units: 2, Effort: 32, Seed: 9}

	oldRev, oldGen, ok := s.Hello("studio")
	if !ok || oldRev != 1 || oldGen == 0 {
		t.Fatalf("old hello rev=%d gen=%d ok=%v", oldRev, oldGen, ok)
	}
	oldScope := Scope{Tenant: "studio", Generation: oldGen}

	shared, err := s.SubmitScope(oldScope, "shared", specOld)
	if err != nil {
		t.Fatal(err)
	}
	oldOnly, err := s.SubmitScope(oldScope, "old-only", specOld)
	if err != nil {
		t.Fatal(err)
	}
	if shared.Job.Serial == oldOnly.Job.Serial || shared.Job.Generation != oldGen {
		t.Fatalf("bad old receipts %+v %+v", shared.Job, oldOnly.Job)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leaseShared := qcMustTakeLease(t, s, ctx, 1)
	leaseOldOnly := qcMustTakeLease(t, s, ctx, 2)
	if s.Snapshot().Running != 2 {
		t.Fatalf("running=%d want 2", s.Snapshot().Running)
	}

	// The removal document drops studio while both jobs are running.
	removed := cfg.Clone()
	delete(removed.Tenants, "studio")
	updated, changes, _, err := s.Update(policy.Update{Expected: 1, Config: removed})
	if err != nil {
		t.Fatalf("removal of busy tenant rejected: %v", err)
	}
	if updated.Version != 2 {
		t.Fatalf("revision=%d want 2", updated.Version)
	}
	var sawRemoval bool
	for _, change := range changes {
		if change.Tenant == "studio" && change.Scope == "tenant" && change.After == nil {
			sawRemoval = true
		}
	}
	if !sawRemoval {
		t.Fatalf("missing removal change: %+v", changes)
	}
	batch := s.TakeRetirements()
	if len(batch) != 1 || batch[0].Generation != oldGen || batch[0].Running != 2 {
		t.Fatalf("retirement batch %+v", batch)
	}
	if _, _, ok := s.Hello("studio"); ok {
		t.Fatal("studio hello accepted while name absent from policy")
	}

	// Immediately re-onboard the same name with a new customer configuration.
	replaced := removed.Clone()
	replaced.Tenants["studio"] = policy.Tenant{Weight: 7, Active: 2, Queued: 64}
	updated, _, _, err = s.Update(policy.Update{Expected: 2, Config: replaced})
	if err != nil {
		t.Fatalf("re-add rejected: %v", err)
	}
	if updated.Version != 3 {
		t.Fatalf("revision=%d want 3", updated.Version)
	}
	_, newGen, ok := s.Hello("studio")
	if !ok || newGen == oldGen {
		t.Fatalf("new hello gen=%d ok=%v (old %d)", newGen, ok, oldGen)
	}
	newScope := Scope{Tenant: "studio", Generation: newGen}

	// Old connection: reads and waits stay pinned to the old generation.
	oldShared, err := s.JobScope(oldScope, "shared")
	if err != nil || oldShared.Generation != oldGen || oldShared.Spec != specOld || oldShared.State != Running {
		t.Fatalf("old job read %+v err=%v", oldShared, err)
	}
	// A brand-new id on the retired connection is refused.
	if _, err := s.SubmitScope(oldScope, "brand-new", specOld); qcFaultCode(err) != "tenant_retired" {
		t.Fatalf("old new submit err=%v code=%q", err, qcFaultCode(err))
	}
	// Idempotent replay of an existing old id still returns the old receipt.
	dup, err := s.SubmitScope(oldScope, "shared", specOld)
	if err != nil || !dup.Duplicate || dup.Job.Serial != shared.Job.Serial {
		t.Fatalf("old duplicate %+v err=%v", dup, err)
	}
	// Same id with different work is a conflict inside the old namespace.
	if _, err := s.SubmitScope(oldScope, "shared", specNew); qcFaultCode(err) != "job_conflict" {
		t.Fatalf("old spec conflict err=%v", err)
	}
	oldPage := s.ListScope(oldScope, "", "", 0, 128)
	if len(oldPage.Jobs) != 2 {
		t.Fatalf("old list has %d jobs", len(oldPage.Jobs))
	}
	for _, job := range oldPage.Jobs {
		if job.Generation != oldGen {
			t.Fatalf("old list leaked generation %d", job.Generation)
		}
	}

	// New connection: the same id is a brand-new job in the new namespace,
	// and old-only ids are invisible.
	newReceipt, err := s.SubmitScope(newScope, "shared", specNew)
	if err != nil {
		t.Fatalf("new submit same id: %v", err)
	}
	if newReceipt.Job.Serial == shared.Job.Serial || newReceipt.Job.Generation != newGen {
		t.Fatalf("new receipt collided with old: %+v", newReceipt.Job)
	}
	newShared, err := s.JobScope(newScope, "shared")
	if err != nil || newShared.Spec != specNew || newShared.Serial != newReceipt.Job.Serial {
		t.Fatalf("new job read %+v err=%v", newShared, err)
	}
	if _, err := s.JobScope(newScope, "old-only"); qcFaultCode(err) != "job_missing" {
		t.Fatalf("new scope saw old-only job: %v", err)
	}
	newPage := s.ListScope(newScope, "", "", 0, 128)
	if len(newPage.Jobs) != 1 || newPage.Jobs[0].ID != "shared" {
		t.Fatalf("new list %+v", newPage.Jobs)
	}

	// Node capacity is shared: both old leases occupy the two slots, so the
	// new generation's job is queued and the snapshot counts both generations.
	snap := s.Snapshot()
	if snap.Running != 2 || snap.Queued != 1 || snap.Parallel != 2 {
		t.Fatalf("snapshot running=%d queued=%d parallel=%d", snap.Running, snap.Queued, snap.Parallel)
	}
	var retiredView *TenantView
	for i := range snap.Retired {
		if snap.Retired[i].Name == "studio" {
			retiredView = &snap.Retired[i]
		}
	}
	if retiredView == nil || retiredView.Generation != oldGen || !retiredView.Retired || retiredView.Active != 2 {
		t.Fatalf("retired view %+v", retiredView)
	}
	activeGens := make(map[uint64]int)
	for _, job := range snap.Active {
		activeGens[job.Generation]++
	}
	if activeGens[oldGen] != 2 {
		t.Fatalf("active jobs by generation %v", activeGens)
	}

	// Finish one old lease successfully; the old session can wait on it.
	qcCompleteLease(t, s, leaseShared, specOld)
	waited, err := s.AwaitScope(ctx, oldScope, "shared")
	if err != nil || waited.State != Succeeded || waited.Serial != shared.Job.Serial {
		t.Fatalf("old await %+v err=%v", waited, err)
	}

	// Cancel the other old lease through the old connection; its slot is
	// released against the old generation's counters.
	canceled, err := s.CancelScope(oldScope, "old-only")
	if err != nil || canceled.Job.State != Canceling {
		t.Fatalf("old cancel %+v err=%v", canceled, err)
	}
	result, err := s.Finish(leaseOldOnly, nil, nil)
	if err != nil || result.Job.State != Canceled {
		t.Fatalf("old canceled finish %+v err=%v", result, err)
	}
	oldOnlyJob, err := s.JobScope(oldScope, "old-only")
	if err != nil || oldOnlyJob.State != Canceled {
		t.Fatalf("old-only after cancel %+v err=%v", oldOnlyJob, err)
	}
	if snap := s.Snapshot(); snap.Running != 0 {
		t.Fatalf("running after old drains = %d", snap.Running)
	}

	// The new generation's job now takes a node slot and completes.
	newLease := qcMustTakeLease(t, s, ctx, 3)
	if newLease.Generation != newGen || newLease.Key.ID != "shared" {
		t.Fatalf("new lease %+v", newLease)
	}
	qcCompleteLease(t, s, newLease, specNew)
	newDone, err := s.AwaitScope(ctx, newScope, "shared")
	if err != nil || newDone.State != Succeeded || newDone.Serial != newReceipt.Job.Serial {
		t.Fatalf("new await %+v err=%v", newDone, err)
	}

	// Operations plane: default lookup sees the current generation; explicit
	// generation pins the old one; unknown generation is a missing job.
	currentAdmin, err := s.JobAdmin(Key{Tenant: "studio", ID: "shared"}, 0)
	if err != nil || currentAdmin.Generation != newGen || currentAdmin.Spec != specNew {
		t.Fatalf("admin default %+v err=%v", currentAdmin, err)
	}
	oldAdmin, err := s.JobAdmin(Key{Tenant: "studio", ID: "shared"}, oldGen)
	if err != nil || oldAdmin.Generation != oldGen || oldAdmin.Serial != shared.Job.Serial {
		t.Fatalf("admin pinned old %+v err=%v", oldAdmin, err)
	}
	if _, err := s.JobAdmin(Key{Tenant: "studio", ID: "shared"}, 99999); qcFaultCode(err) != "job_missing" {
		t.Fatalf("admin bad gen err=%v", err)
	}
}

// TestQCRetiredGenerationDrainsUnderNodeCap ensures queued work left in
// a retired generation is still scheduled and that the node parallel budget
// is never exceeded across generations.
func TestQCRetiredGenerationDrainsUnderNodeCap(t *testing.T) {
	cfg := policy.Default()
	cfg.Parallel = 1
	cfg.Tenants["studio"] = policy.Tenant{Weight: 3, Active: 2, Queued: 64}
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Scan, Units: 1, Effort: 16}
	_, oldGen, _ := s.Hello("studio")
	oldScope := Scope{Tenant: "studio", Generation: oldGen}
	ids := []string{"q1", "q2", "q3"}
	for _, id := range ids {
		if _, err := s.SubmitScope(oldScope, id, spec); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := qcMustTakeLease(t, s, ctx, 1) // q1 running

	removed := cfg.Clone()
	delete(removed.Tenants, "studio")
	if _, _, _, err := s.Update(policy.Update{Expected: 1, Config: removed}); err != nil {
		t.Fatal(err)
	}
	replaced := removed.Clone()
	replaced.Tenants["studio"] = policy.Tenant{Weight: 3, Active: 1, Queued: 64}
	if _, _, _, err := s.Update(policy.Update{Expected: 2, Config: replaced}); err != nil {
		t.Fatal(err)
	}
	_, newGen, _ := s.Hello("studio")
	newScope := Scope{Tenant: "studio", Generation: newGen}
	if _, err := s.SubmitScope(newScope, "n1", spec); err != nil {
		t.Fatal(err)
	}

	completed := 0
	finishOne := func(lease Lease) {
		t.Helper()
		if snap := s.Snapshot(); snap.Running > cfg.Parallel {
			t.Fatalf("node cap exceeded: running=%d parallel=%d", snap.Running, cfg.Parallel)
		}
		qcCompleteLease(t, s, lease, spec)
		completed++
	}
	finishOne(first) // q1
	for completed < 4 {
		lease, ok := s.Take(ctx, completed+1)
		if !ok {
			t.Fatalf("only %d jobs completed, no further lease: snapshot %+v", completed, s.Snapshot())
		}
		finishOne(lease)
	}
	for _, id := range ids {
		job, err := s.JobScope(oldScope, id)
		if err != nil || job.State != Succeeded || job.Generation != oldGen {
			t.Fatalf("old queued job %s: %+v err=%v", id, job, err)
		}
	}
	n1, err := s.JobScope(newScope, "n1")
	if err != nil || n1.State != Succeeded || n1.Generation != newGen {
		t.Fatalf("new job %+v err=%v", n1, err)
	}
}

// TestQCPreviewRetirementDoesNotChangeRevision checks the preview documents the
// pending retirement without mutating state.
func TestQCPreviewRetirementDoesNotChangeRevision(t *testing.T) {
	cfg := policy.Default()
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Interactive, Units: 1, Effort: 8}
	if _, err := s.Submit(Key{Tenant: "studio", ID: "p1"}, spec); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease := qcMustTakeLease(t, s, ctx, 1)
	qcCompleteLease(t, s, lease, spec)

	removed := cfg.Clone()
	delete(removed.Tenants, "studio")
	preview, err := s.Preview(policy.Update{Expected: 1, Config: removed})
	if err != nil {
		t.Fatalf("preview removal: %v", err)
	}
	if len(preview.Retirements) != 1 || preview.Retirements[0].Tenant != "studio" {
		t.Fatalf("retirements %+v", preview.Retirements)
	}
	if s.Version() != 1 {
		t.Fatal("preview changed revision")
	}
	if _, _, _, err := s.Update(policy.Update{Expected: 1, Config: removed}); err != nil {
		t.Fatalf("update after preview: %v", err)
	}
}
