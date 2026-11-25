package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func TestReductionKeepsPriorLeaseAndUsesCurrentQuota(t *testing.T) {
	cfg := policy.Default()
	cfg.Parallel = 2
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Interactive, Units: 2, Effort: 32}
	for _, id := range []string{"first", "second", "third"} {
		if _, err := s.Submit(Key{"studio", id}, spec); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, _ := s.Take(ctx, 1)
	second, _ := s.Take(ctx, 2)
	cfg.Parallel = 1
	preview, err := s.Preview(policy.Update{Expected: 1, Config: cfg})
	if err != nil || preview.Node.ActiveOverage != 1 || s.Version() != 1 {
		t.Fatalf("preview %+v: %v", preview, err)
	}
	updated, _, _, err := s.Update(policy.Update{Expected: 1, Config: cfg})
	if err != nil || updated.Version != 2 || first.Context.Err() != nil || second.Context.Err() != nil {
		t.Fatalf("update %+v: %v", updated, err)
	}
	finish := func(l Lease) {
		t.Helper()
		if !s.Progress(l, work.Progress{Units: 2, Operations: 64}) {
			t.Fatal("valid progress was refused")
		}
		result, err := s.Finish(l, nil, func() (Artifact, error) { return Artifact{Size: 128, SHA256: "receipt"}, nil })
		if err != nil || result.Job.State != Succeeded {
			t.Fatalf("finish %+v: %v", result, err)
		}
	}
	finish(first)
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if _, ok := s.Take(short, 3); ok {
		t.Fatal("granted at the reduced capacity")
	}
	finish(second)
	next, ok := s.Take(ctx, 3)
	if !ok || next.Revision != 2 || next.Key.ID != "third" {
		t.Fatalf("next %+v", next)
	}
	finish(next)
}

func TestCancelRejectsPublicationAndPreservesLeaseUntilFinish(t *testing.T) {
	var kinds []string
	s, err := New(policy.Default(), nil, func(kind string, _ time.Time, _ Job) { kinds = append(kinds, kind) })
	if err != nil {
		t.Fatal(err)
	}
	spec := work.Spec{Class: policy.Scan, Units: 1, Effort: 32}
	key := Key{"archive", "scan"}
	receipt, err := s.Submit(key, spec)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.Submit(key, spec)
	if err != nil || !again.Duplicate || again.Job.Serial != receipt.Job.Serial {
		t.Fatalf("duplicate %+v: %v", again, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, ok := s.Take(ctx, 1)
	if !ok {
		t.Fatal("no lease")
	}
	update, err := s.Cancel(key)
	if err != nil || update.Job.State != Canceling || s.Snapshot().Running != 1 || !errors.Is(lease.Context.Err(), context.Canceled) {
		t.Fatalf("cancel %+v: %v", update, err)
	}
	result, err := s.Finish(lease, nil, func() (Artifact, error) {
		t.Error("publish called after cancel")
		return Artifact{}, nil
	})
	if err != nil || result.Job.State != Canceled || s.Snapshot().Running != 0 {
		t.Fatalf("finish %+v: %v", result, err)
	}
	if len(kinds) != 4 || kinds[0] != "accepted" || kinds[1] != "started" || kinds[2] != "cancel_requested" || kinds[3] != "finished" {
		t.Fatalf("transitions %v", kinds)
	}
}
