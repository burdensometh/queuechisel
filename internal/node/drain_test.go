package node

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

// TestDrainDeadlineOrchestration drives a real Node on loopback ephemeral
// ports: four long leases occupy the parallel slots and one job is queued.
// Arming a short deadline must immediately terminalize the queued job, kill
// the active leases at the deadline, remove every staged artifact and close
// the node.
func TestDrainDeadlineOrchestration(t *testing.T) {
	cfg := Defaults()
	cfg.TCP = "127.0.0.1:0"
	cfg.HTTP = "127.0.0.1:0"
	cfg.Data = t.TempDir()
	n, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Close(ctx)
	})

	long := work.Spec{Class: policy.Interactive, Units: 512, Effort: 32768, Seed: 42}
	ids := []string{"long-1", "long-2", "long-3", "long-4", "queued-1"}
	for _, id := range ids {
		if _, err := n.Submit(queue.Key{Tenant: "studio", ID: id}, long); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	deadlineCh := time.After(5 * time.Second)
	for n.Activity().Running < 4 {
		select {
		case <-deadlineCh:
			t.Fatalf("timed out waiting for leases: %+v", n.Activity())
		case <-time.After(5 * time.Millisecond):
		}
	}

	info, err := n.StartDrain(queue.DrainOptions{Deadline: deadline, Linger: 80 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if info.QueuedCanceled != 1 {
		t.Fatalf("queued_canceled=%d info=%+v", info.QueuedCanceled, info)
	}

	// The never-leased job already has an explicit terminal state.
	queued, err := n.Job(queue.Key{Tenant: "studio", ID: "queued-1"})
	if err != nil {
		t.Fatal(err)
	}
	if queued.State != queue.Canceled || queued.Reason != queue.DrainReasonQueued {
		t.Fatalf("queued job state=%s reason=%q", queued.State, queued.Reason)
	}

	select {
	case <-n.Done():
	case <-time.After(20 * time.Second):
		t.Fatal("node did not close after drain")
	}

	var queuedReason, deadlineReason int
	for _, id := range ids {
		job, err := n.Job(queue.Key{Tenant: "studio", ID: id})
		if err != nil {
			t.Fatalf("job %s after close: %v", id, err)
		}
		if !job.State.Terminal() {
			t.Fatalf("job %s left in state %s", id, job.State)
		}
		switch job.Reason {
		case queue.DrainReasonQueued:
			queuedReason++
		case queue.DrainReasonDeadline:
			deadlineReason++
		default:
			t.Fatalf("job %s ended state=%s reason=%q", id, job.State, job.Reason)
		}
	}
	if queuedReason != 1 || deadlineReason != 4 {
		t.Fatalf("reasons queued=%d deadline=%d", queuedReason, deadlineReason)
	}

	status, ok := n.DrainStatus()
	if !ok || status.Phase != queue.DrainComplete || status.ForcedCanceled != 4 {
		t.Fatalf("final drain status %+v ok=%v", status, ok)
	}
	// Re-arming is idempotent after close.
	if again, err := n.StartDrain(queue.DrainOptions{Deadline: time.Now().Add(time.Second)}); err != nil || again.Phase != queue.DrainComplete {
		t.Fatalf("idempotent re-arm after close: %+v err=%v", again, err)
	}

	entries, err := os.ReadDir(n.Startup().Directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".pending-") {
			t.Fatalf("partial artifact left behind: %s", filepath.Join(n.Startup().Directory, name))
		}
		if filepath.Ext(name) == ".qca" {
			t.Fatalf("published artifact for killed drain job left behind: %s", name)
		}
	}
}
