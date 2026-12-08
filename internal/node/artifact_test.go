package node_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/node"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

func startNode(t *testing.T, quota int64, retained int) *node.Node {
	t.Helper()
	cfg := node.Defaults()
	cfg.TCP, cfg.HTTP = "127.0.0.1:0", "127.0.0.1:0"
	cfg.Data = t.TempDir()
	cfg.Quota = quota
	cfg.Policy.Retained = retained
	n, err := node.Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := n.Close(ctx); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return n
}

func runJob(t *testing.T, ctx context.Context, client *wire.Client, id string, spec work.Spec) queue.Job {
	t.Helper()
	receipt, err := client.Submit(ctx, id, spec)
	if err != nil {
		t.Fatalf("submit %s: %v", id, err)
	}
	job, err := client.Await(ctx, id, 5*time.Second)
	if err != nil {
		t.Fatalf("await %s: %v", id, err)
	}
	if job.Serial != receipt.Job.Serial {
		t.Fatalf("job %s serial changed", id)
	}
	return job
}

// Downloading an artifact while its receipt is evicted must still yield the
// complete original bytes, keep its quota charged until the last reader
// leaves, refuse new work that would exceed the budget, and release the space
// immediately when the reader closes.
func TestEvictedArtifactStaysChargedWhileDownloading(t *testing.T) {
	quota := int64(9 << 20)
	n := startNode(t, quota, 1)
	startup := n.Startup()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := wire.OpenClient(ctx, startup.TCP, "studio", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Each artifact is about 4 MiB, so two fit in the quota but a third
	// cannot join while both are charged. The size also exceeds any socket
	// buffer, keeping the download mid-stream while the receipt is evicted.
	spec := work.Spec{Class: policy.Render, Units: 64, Effort: 65536, Seed: 3}
	per := artifact.ExpectedSize(spec)

	first := runJob(t, ctx, client, "keeper", spec)
	if first.State != queue.Succeeded || first.Artifact == nil {
		t.Fatalf("first job %+v", first)
	}

	// Begin downloading the first artifact and hold it open mid-stream.
	res, err := http.Get(startup.HTTP + "/jobs/studio/keeper/artifact")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.ContentLength != per {
		t.Fatalf("download length %d, want %d", res.ContentLength, per)
	}
	head := make([]byte, 4096)
	if _, err := io.ReadFull(res.Body, head); err != nil {
		t.Fatal(err)
	}

	// Completing another job evicts the first receipt while its download is
	// still in progress.
	runJob(t, ctx, client, "second", spec)

	if got := n.Metrics(1, false).Artifacts; got.Bytes != 2*per {
		t.Fatalf("evicted artifact left the budget: %+v", got)
	}
	// The retired receipt can no longer be opened for a fresh download.
	second, err := http.Get(startup.HTTP + "/jobs/studio/keeper/artifact")
	if err != nil {
		t.Fatal(err)
	}
	second.Body.Close()
	if second.StatusCode != http.StatusNotFound {
		t.Fatalf("retired artifact reopened with %s", second.Status)
	}

	// A new job that would exceed the budget fails explicitly.
	failed := runJob(t, ctx, client, "overflow", spec)
	if failed.State != queue.Failed || !strings.Contains(failed.Error, "artifact capacity exhausted") {
		t.Fatalf("overflow job %+v", failed)
	}

	// The rest of the original content is still delivered in full.
	rest, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("resume download: %v", err)
	}
	full := append(head, rest...)
	if int64(len(full)) != per {
		t.Fatalf("download ended at %d of %d bytes", len(full), per)
	}
	sum := sha256.Sum256(full)
	if hex.EncodeToString(sum[:]) != first.Artifact.SHA256 {
		t.Fatal("downloaded bytes differ from the receipt")
	}

	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	// The retired first artifact and the later evicted second one are both
	// released once no reader holds them.
	if got := n.Metrics(1, false).Artifacts; got.Bytes != 0 {
		t.Fatalf("space was not released after the last reader left: %+v", got)
	}
	// The released space is immediately usable again.
	recovered := runJob(t, ctx, client, "recovered", spec)
	if recovered.State != queue.Succeeded || recovered.Artifact == nil {
		t.Fatalf("recovered job %+v", recovered)
	}
}

// A reader that disconnects early must release its charge just the same.
func TestAbortedDownloadReleasesSpace(t *testing.T) {
	quota := int64(9 << 20)
	n := startNode(t, quota, 1)
	startup := n.Startup()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := wire.OpenClient(ctx, startup.TCP, "studio", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	spec := work.Spec{Class: policy.Render, Units: 64, Effort: 65536, Seed: 5}
	per := artifact.ExpectedSize(spec)
	first := runJob(t, ctx, client, "aborted", spec)
	if first.State != queue.Succeeded || first.Artifact == nil {
		t.Fatalf("first job %+v", first)
	}
	res, err := http.Get(startup.HTTP + "/jobs/studio/aborted/artifact")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(res.Body, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	runJob(t, ctx, client, "neighbour", spec)
	if got := n.Metrics(1, false).Artifacts; got.Bytes != 2*per {
		t.Fatalf("held download not charged: %+v", got)
	}
	// Simulate an early disconnect. The handler notices and releases the
	// retired artifact once it returns.
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := n.Metrics(1, false).Artifacts
		if got.Bytes == per {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("early disconnect kept the charge: %+v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
	recovered := runJob(t, ctx, client, "after-abort", spec)
	if recovered.State != queue.Succeeded || recovered.Artifact == nil {
		t.Fatalf("recovered job %+v", recovered)
	}
}
