package queue

import (
	"context"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func testConfig() policy.Config {
	cfg := policy.Default()
	cfg.Parallel = 1
	for class, lane := range cfg.Lanes {
		lane.Weight = 1
		cfg.Lanes[class] = lane
	}
	studio := cfg.Tenants["studio"]
	studio.Weight = 1
	cfg.Tenants["studio"] = studio
	archive := cfg.Tenants["archive"]
	archive.Weight = 1
	cfg.Tenants["archive"] = archive
	return cfg
}

func snapshotCharged(t *testing.T, s *Scheduler, tenant string, class policy.Class) (int64, int64) {
	t.Helper()
	snap := s.Snapshot()
	for _, tv := range snap.Tenants {
		if tv.Name != tenant {
			continue
		}
		for _, lv := range tv.Lanes {
			if lv.Class == class {
				return tv.Charged, lv.Charged
			}
		}
		t.Fatalf("lane %s for tenant %s missing from snapshot", class, tenant)
	}
	t.Fatalf("tenant %s missing from snapshot", tenant)
	return 0, 0
}

// TestCancelSettlesMeasuredWorkAndFreesSmallJob reproduces the contention
// scenario: a large studio lease is canceled after half its work; a small
// studio job waits behind it while an archive job competes. Without
// settlement the stale whole-item charge ties the tenant clocks and the
// archive job wins on serial order; after settlement the small studio job is
// granted next.
func TestCancelSettlesMeasuredWorkAndFreesSmallJob(t *testing.T) {
	s, err := New(testConfig(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	big := work.Spec{Class: policy.Interactive, Units: 10, Effort: 64, Seed: 1}
	small := work.Spec{Class: policy.Interactive, Units: 1, Effort: 64, Seed: 2}
	rival := work.Spec{Class: policy.Scan, Units: 1, Effort: 256, Seed: 3}

	bigKey := Key{Tenant: "studio", ID: "big"}
	if _, err := s.Submit(bigKey, big); err != nil {
		t.Fatal(err)
	}
	leaseBig, ok := s.Take(ctx, 1)
	if !ok || leaseBig.Key != bigKey {
		t.Fatalf("big lease not granted: %+v ok=%v", leaseBig, ok)
	}
	// Whole-item grant increments with weight 1 on both shares:
	// weightedCost(C=10, 1) = ceil(1024*10/1) = 10240.
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 10240 || lc != 10240 {
		t.Fatalf("grant charges tenant=%d lane=%d, want 10240/10240", tc, lc)
	}

	// The competitor arrives while the big lease holds the only slot, then
	// the same-tenant small job queues behind the canceled one's tenant clock.
	rivalKey := Key{Tenant: "archive", ID: "rival"}
	if _, err := s.Submit(rivalKey, rival); err != nil {
		t.Fatal(err)
	}
	smallKey := Key{Tenant: "studio", ID: "small"}
	if _, err := s.Submit(smallKey, small); err != nil {
		t.Fatal(err)
	}

	update, err := s.Cancel(bigKey)
	if err != nil || update.Job.State != Canceling {
		t.Fatalf("cancel big: %+v %v", update, err)
	}
	// The slot and the full estimate stay in place until execution returns.
	if snap := s.Snapshot(); snap.Running != 1 {
		t.Fatalf("running=%d during canceling, want 1", snap.Running)
	}
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 10240 || lc != 10240 {
		t.Fatalf("charge moved before finish: tenant=%d lane=%d", tc, lc)
	}

	// Five of ten units (320 of 640 rounds) actually completed.
	if !s.Progress(leaseBig, work.Progress{Units: 5, Operations: 320}) {
		t.Fatal("half-unit progress was refused")
	}
	result, err := s.Finish(leaseBig, nil, func() (Artifact, error) {
		t.Fatal("publish must not run for a canceled lease")
		return Artifact{}, nil
	})
	if err != nil || result.Job.State != Canceled {
		t.Fatalf("finish canceled: %+v %v", result, err)
	}
	st := result.Job.Settlement
	if st == nil {
		t.Fatal("canceled job carries no settlement record")
	}
	// Half of the scaled increment: ceil(1024*10*320/(640*1)) = 5120.
	if st.CompletedWork != 320 || st.TotalWork != 640 {
		t.Fatalf("work accounting %+v", st)
	}
	if st.TenantCharge != 5120 || st.LaneCharge != 5120 || st.TenantRefund != 5120 || st.LaneRefund != 5120 {
		t.Fatalf("settlement shares %+v", st)
	}
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 5120 || lc != 5120 {
		t.Fatalf("after settle tenant=%d lane=%d, want 5120/5120", tc, lc)
	}
	if tc, _ := snapshotCharged(t, s, "archive", policy.Scan); tc != 10240 {
		t.Fatalf("archive tenant clock=%d, want 10240 floor anchor", tc)
	}

	if snap := s.Snapshot(); snap.Running != 0 {
		t.Fatalf("running=%d after finish, want 0", snap.Running)
	}
	next, ok := s.Take(ctx, 2)
	if !ok {
		t.Fatal("no lease granted after settlement")
	}
	if next.Key != smallKey {
		t.Fatalf("granted %+v, want the same-tenant small job %s", next.Key, smallKey.ID)
	}
	if !s.Progress(next, work.Progress{Units: 1, Operations: 64}) {
		t.Fatal("full small-job progress refused")
	}
	if _, err := s.Finish(next, nil, func() (Artifact, error) {
		return Artifact{Size: 40, SHA256: "ok"}, nil
	}); err != nil {
		t.Fatalf("finish small: %v", err)
	}
}

// TestCancelBeforeStartBillsNothing covers a queued cancellation (the lease
// was never issued) and a running cancellation with zero measured work.
func TestCancelBeforeStartBillsNothing(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		s, err := New(policy.Default(), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		key := Key{Tenant: "studio", ID: "queued"}
		spec := work.Spec{Class: policy.Interactive, Units: 3, Effort: 64}
		if _, err := s.Submit(key, spec); err != nil {
			t.Fatal(err)
		}
		result, err := s.Cancel(key)
		if err != nil || result.Job.State != Canceled {
			t.Fatalf("queued cancel %+v %v", result, err)
		}
		if result.Job.Settlement != nil {
			t.Fatalf("queued cancel must not settle a lease: %+v", result.Job.Settlement)
		}
		if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 0 || lc != 0 {
			t.Fatalf("queued cancel touched clocks: tenant=%d lane=%d", tc, lc)
		}
	})

	t.Run("running zero progress", func(t *testing.T) {
		s, err := New(policy.Default(), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		key := Key{Tenant: "studio", ID: "cold"}
		spec := work.Spec{Class: policy.Interactive, Units: 4, Effort: 64} // Cost=4
		if _, err := s.Submit(key, spec); err != nil {
			t.Fatal(err)
		}
		lease, ok := s.Take(ctx, 1)
		if !ok {
			t.Fatal("no lease")
		}
		// Default weights: studio tenant 3, interactive lane 6.
		wantTenant := weightedCost(spec.Cost(), 3) // ceil(4096/3)=1366
		wantLane := weightedCost(spec.Cost(), 6)   // ceil(4096/6)=683
		if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != wantTenant || lc != wantLane {
			t.Fatalf("grant charges %d/%d want %d/%d", tc, lc, wantTenant, wantLane)
		}
		if _, err := s.Cancel(key); err != nil {
			t.Fatal(err)
		}
		result, err := s.Finish(lease, nil, func() (Artifact, error) {
			t.Fatal("publish after cancel")
			return Artifact{}, nil
		})
		if err != nil || result.Job.State != Canceled {
			t.Fatalf("finish %+v %v", result, err)
		}
		st := result.Job.Settlement
		if st == nil || st.CompletedWork != 0 || st.TenantRefund != wantTenant || st.LaneRefund != wantLane {
			t.Fatalf("zero-work settlement %+v", st)
		}
		if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 0 || lc != 0 {
			t.Fatalf("clocks after full refund: tenant=%d lane=%d", tc, lc)
		}
	})
}

// TestSettlementUsesGrantWeightsAndOnceOnly interleaves a weight replacement
// with cancellation. The old lease is re-priced with the weights frozen at
// its grant and settles once; the next grant carries revision 2 and uses the
// new weights.
func TestSettlementUsesGrantWeightsAndOnceOnly(t *testing.T) {
	cfg := policy.Default()
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	key := Key{Tenant: "studio", ID: "old"}
	spec := work.Spec{Class: policy.Interactive, Units: 1, Effort: 64} // Cost=1, total=64
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	old, ok := s.Take(ctx, 1)
	if !ok || old.Revision != 1 {
		t.Fatalf("old lease %+v ok=%v", old, ok)
	}
	oldTenantGrant := weightedCost(1, 3) // 342
	oldLaneGrant := weightedCost(1, 6)   // 171
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != oldTenantGrant || lc != oldLaneGrant {
		t.Fatalf("old grant charges %d/%d", tc, lc)
	}
	if _, err := s.Cancel(key); err != nil {
		t.Fatal(err)
	}
	// Exactly half of the single unit's rounds finished inside the unit.
	if !s.Progress(old, work.Progress{Units: 0, Operations: 32, Work: 32}) {
		t.Fatal("intra-unit half progress refused")
	}

	next := cfg.Clone()
	studio := next.Tenants["studio"]
	studio.Weight = 12
	studio.Lanes = map[policy.Class]policy.Lane{
		policy.Interactive: {Weight: 2, Active: 4, Queued: 128},
	}
	next.Tenants["studio"] = studio
	revision, _, _, err := s.Update(policy.Update{Expected: 1, Config: next})
	if err != nil || revision.Version != 2 {
		t.Fatalf("policy update %+v: %v", revision, err)
	}

	result, err := s.Finish(old, nil, nil)
	if err != nil || result.Job.State != Canceled {
		t.Fatalf("old finish %+v %v", result, err)
	}
	st := result.Job.Settlement
	if st == nil || st.TenantWeight != 3 || st.LaneWeight != 6 {
		t.Fatalf("settlement did not freeze grant weights: %+v", st)
	}
	// Half work under the OLD weights:
	// tenant ceil(1024*1*32/(64*3)) = 171; lane ceil(.../(64*6)) = 86.
	if st.TenantCharge != 171 || st.LaneCharge != 86 {
		t.Fatalf("old-weight settlement charges %d/%d", st.TenantCharge, st.LaneCharge)
	}
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 171 || lc != 86 {
		t.Fatalf("clocks after old-lease settle %d/%d, want 171/86", tc, lc)
	}

	// The stale lease cannot settle again.
	if _, err := s.Finish(old, nil, nil); err == nil {
		t.Fatal("second Finish of a settled lease succeeded")
	}
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 171 || lc != 86 {
		t.Fatalf("clocks moved on duplicate finish: %d/%d", tc, lc)
	}
	if again, err := s.Cancel(key); err != nil || again.Job.State != Canceled {
		t.Fatalf("repeated cancel on terminal job: %+v %v", again, err)
	}

	// A fresh submission and grant use the new revision and weights.
	newKey := Key{Tenant: "studio", ID: "new"}
	if _, err := s.Submit(newKey, spec); err != nil {
		t.Fatal(err)
	}
	fresh, ok := s.Take(ctx, 2)
	if !ok || fresh.Key != newKey || fresh.Revision != 2 {
		t.Fatalf("fresh lease %+v ok=%v", fresh, ok)
	}
	// Submission re-anchors empty clocks to the monotone floors: tenant
	// service starts at max(171, floor 342)=342; lane at max(86, tenant
	// floor 171)=171. New increments use weights 12 and 2: 86 and 512.
	if tc, lc := snapshotCharged(t, s, "studio", policy.Interactive); tc != 342+86 || lc != 171+512 {
		t.Fatalf("new-weight grant clocks %d/%d, want %d/%d", tc, lc, 342+86, 171+512)
	}
	if !s.Progress(fresh, work.Progress{Units: 1, Operations: 64}) {
		t.Fatal("fresh progress refused")
	}
	if _, err := s.Finish(fresh, nil, func() (Artifact, error) {
		return Artifact{Size: 40, SHA256: "ok"}, nil
	}); err != nil {
		t.Fatalf("finish fresh: %v", err)
	}
}

// TestSettlementDoesNotAffectSucceededLease verifies full completion keeps
// the exact grant charge (no refund, no settlement record needed beyond a
// zero adjustment path).
func TestSettlementDoesNotAffectSucceededLease(t *testing.T) {
	s, err := New(testConfig(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	key := Key{Tenant: "studio", ID: "done"}
	spec := work.Spec{Class: policy.Scan, Units: 2, Effort: 256} // Cost=2
	if _, err := s.Submit(key, spec); err != nil {
		t.Fatal(err)
	}
	lease, ok := s.Take(ctx, 1)
	if !ok {
		t.Fatal("no lease")
	}
	grantTenant := weightedCost(spec.Cost(), 1) // 2048
	grantLane := weightedCost(spec.Cost(), 1)   // testConfig sets scan weight 1
	if tc, lc := snapshotCharged(t, s, "studio", policy.Scan); tc != grantTenant || lc != grantLane {
		t.Fatalf("grant %d/%d", tc, lc)
	}
	if !s.Progress(lease, work.Progress{Units: 2, Operations: 512}) {
		t.Fatal("full progress refused")
	}
	result, err := s.Finish(lease, nil, func() (Artifact, error) {
		return Artifact{Size: 48, SHA256: "scan"}, nil
	})
	if err != nil || result.Job.State != Succeeded {
		t.Fatalf("finish %+v %v", result, err)
	}
	if result.Job.Settlement != nil {
		t.Fatalf("succeeded job must not be settled as canceled: %+v", result.Job.Settlement)
	}
	if tc, lc := snapshotCharged(t, s, "studio", policy.Scan); tc != grantTenant || lc != grantLane {
		t.Fatalf("succeeded lease charge changed: %d/%d want %d/%d", tc, lc, grantTenant, grantLane)
	}
}
