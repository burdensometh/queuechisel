package queue

import (
	"context"
	"strings"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func TestSubmitPinsRenderInputGenerationAtAcceptance(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := work.InputIdentity{Generation: 1, Size: 4 << 20, SHA256: strings.Repeat("a", 64)}
	current := first
	s.SetInputIdentityProvider(func() work.InputIdentity { return current })

	renderSpec := work.Spec{Class: policy.Render, Units: 2, Effort: 256, Seed: 5}
	receipt, err := s.Submit(Key{Tenant: "studio", ID: "render-before"}, renderSpec)
	if err != nil {
		t.Fatal(err)
	}
	job := receipt.Job
	if job.Input == nil || *job.Input != first {
		t.Fatalf("render receipt not pinned to gen1: %+v", job.Input)
	}
	if job.InputGeneration != 1 || job.InputRevision != 1 || job.InputSHA256 != first.SHA256 ||
		job.InputSize != first.Size || job.RenderInput == nil || *job.RenderInput != first {
		t.Fatalf("flat input aliases wrong: %+v", job)
	}

	// Non-render classes carry no input pin.
	interactiveSpec := work.Spec{Class: policy.Interactive, Units: 1, Effort: 32}
	interactive, err := s.Submit(Key{Tenant: "studio", ID: "cpu-job"}, interactiveSpec)
	if err != nil {
		t.Fatal(err)
	}
	if interactive.Job.Input != nil || interactive.Job.InputSHA256 != "" {
		t.Fatalf("interactive job must not carry an input pin: %+v", interactive.Job)
	}

	// An idempotent re-submit returns the same pinned generation.
	again, err := s.Submit(Key{Tenant: "studio", ID: "render-before"}, renderSpec)
	if err != nil || !again.Duplicate || again.Job.Input == nil || again.Job.Input.Generation != 1 {
		t.Fatalf("duplicate receipt lost its pin: %+v %v", again, err)
	}

	// Switch the provider (the node swaps the registry pointer) and accept a
	// new job; the earlier job keeps its generation-1 pin.
	current = work.InputIdentity{Generation: 2, Size: 1 << 16, SHA256: strings.Repeat("b", 64)}
	after, err := s.Submit(Key{Tenant: "studio", ID: "render-after"}, renderSpec)
	if err != nil {
		t.Fatal(err)
	}
	if after.Job.Input == nil || after.Job.Input.Generation != 2 || after.Job.Input.SHA256 != current.SHA256 {
		t.Fatalf("new render job not pinned to gen2: %+v", after.Job.Input)
	}
	old, err := s.Job(Key{Tenant: "studio", ID: "render-before"})
	if err != nil {
		t.Fatal(err)
	}
	if old.Input == nil || old.Input.Generation != 1 {
		t.Fatalf("pre-switch job pin changed: %+v", old.Input)
	}

	// The lease handed to a worker carries the acceptance pin. The weighted
	// scheduler may grant the cheaper interactive job first, so drain other
	// leases until the pinned render job is granted.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	publish := func() (Artifact, error) { return Artifact{Size: 1, SHA256: "receipt"}, nil }
	for {
		lease, ok := s.Take(ctx, 1)
		if !ok {
			t.Fatal("no lease granted")
		}
		if lease.Key.ID == "render-before" {
			if lease.Input == nil || lease.Input.Generation != 1 {
				t.Fatalf("lease pin wrong: %+v key=%+v", lease.Input, lease.Key)
			}
			if _, err := s.Finish(lease, nil, publish); err != nil {
				t.Fatal(err)
			}
			break
		}
		progress := work.Progress{Units: lease.Spec.Units, Operations: uint64(lease.Spec.Units * lease.Spec.Effort)}
		if !s.Progress(lease, progress) {
			t.Fatalf("valid progress refused for %s", lease.Key.ID)
		}
		if _, err := s.Finish(lease, nil, publish); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSchedulerWithoutInputProviderLeavesJobsUnpinned(t *testing.T) {
	s, err := New(policy.Default(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := s.Submit(Key{Tenant: "studio", ID: "legacy-render"},
		work.Spec{Class: policy.Render, Units: 1, Effort: 256})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Job.Input != nil || receipt.Job.InputGeneration != 0 {
		t.Fatalf("job should be unpinned without a provider: %+v", receipt.Job)
	}
}
