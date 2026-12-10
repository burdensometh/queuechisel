package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

func awaitTerminal(t *testing.T, client *wire.Client, id string) queue.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		job, err := client.Await(ctx, id, 750*time.Millisecond)
		if err == nil {
			if job.State.Terminal() {
				return job
			}
			continue
		}
		var remote *wire.RemoteError
		if errors.As(err, &remote) && remote.Fault.Code == "wait_expired" {
			continue
		}
		t.Fatalf("await %s: %v", id, err)
		return queue.Job{}
	}
}

func TestNodeOnlineInputReplacementPinsJobs(t *testing.T) {
	cfg := Defaults()
	cfg.TCP = "127.0.0.1:0"
	cfg.HTTP = "127.0.0.1:0"
	cfg.Data = t.TempDir()
	cfg.Quota = 64 << 20

	n, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	defer func() {
		if err := n.Close(closeCtx); err != nil {
			t.Errorf("node close: %v", err)
		}
	}()

	startup := n.Startup()
	op, err := wire.NewOperator(startup.HTTP, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	ctx := context.Background()

	health, err := op.Health(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if health.Input == nil || health.Input.Generation != 1 {
		t.Fatalf("health input %+v", health.Input)
	}
	view, err := op.InputStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if view.Generation != 1 || len(view.Generations) != 1 {
		t.Fatalf("initial input view %+v", view)
	}

	client, err := wire.OpenClient(ctx, startup.TCP, "studio", 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	render := work.Spec{Class: policy.Render, Units: 3, Effort: 256, Seed: 42}
	receipt, err := client.Submit(ctx, "go-gen1", render)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Job.Input == nil || receipt.Job.Input.Generation != 1 {
		t.Fatalf("gen1 receipt pin %+v", receipt.Job.Input)
	}
	job1 := awaitTerminal(t, client, "go-gen1")
	if job1.State != queue.Succeeded {
		t.Fatalf("gen1 job state %s error %s", job1.State, job1.Error)
	}
	inspection, err := op.VerifyArtifact(ctx, job1)
	if err != nil {
		t.Fatalf("verify gen1 artifact: %v", err)
	}
	if inspection.Header.Serial != job1.Serial {
		t.Fatalf("artifact serial %d != receipt %d", inspection.Header.Serial, job1.Serial)
	}

	// Prepare a distinct candidate and switch online.
	candidate := make([]byte, 128<<10)
	for i := range candidate {
		candidate[i] = byte(0x50 + i%97)
	}
	candidatePath := filepath.Join(t.TempDir(), "go-candidate.input")
	if err := os.WriteFile(candidatePath, candidate, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(candidate)
	wantSHA := hex.EncodeToString(sum[:])

	view2, err := op.ReplaceInputPath(ctx, candidatePath, 0)
	if err != nil {
		t.Fatalf("replace input: %v", err)
	}
	if view2.Generation != 2 || view2.SHA256 != wantSHA || view2.Previous == nil ||
		view2.Previous.Generation != 1 {
		t.Fatalf("replace view %+v", view2)
	}

	// The alias route GET /input reports the same current generation.
	resp, err := http.Get(startup.HTTP + "/input")
	if err != nil {
		t.Fatal(err)
	}
	var aliasView wire.InputView
	if err := json.NewDecoder(resp.Body).Decode(&aliasView); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || aliasView.Generation != 2 {
		t.Fatalf("alias /input status=%d view=%+v", resp.StatusCode, aliasView)
	}

	// A job accepted after the switch is pinned to generation 2.
	receipt2, err := client.Submit(ctx, "go-gen2", render)
	if err != nil {
		t.Fatal(err)
	}
	if receipt2.Job.Input == nil || receipt2.Job.Input.Generation != 2 ||
		receipt2.Job.Input.SHA256 != wantSHA {
		t.Fatalf("gen2 receipt pin %+v", receipt2.Job.Input)
	}
	job2 := awaitTerminal(t, client, "go-gen2")
	if job2.State != queue.Succeeded {
		t.Fatalf("gen2 job state %s error %s", job2.State, job2.Error)
	}
	if job2.Input == nil || job2.Input.Generation != 2 {
		t.Fatalf("terminal gen2 job pin %+v", job2.Input)
	}
	if _, err := op.VerifyArtifact(ctx, job2); err != nil {
		t.Fatalf("verify gen2 artifact: %v", err)
	}

	// An invalid candidate is rejected with the operations fault code and the
	// current generation remains 2.
	_, err = op.ReplaceInputPath(ctx, filepath.Join(t.TempDir(), "missing"), 0)
	var remote *wire.RemoteError
	if !errors.As(err, &remote) || remote.Fault.Code != "invalid_input" {
		t.Fatalf("expected invalid_input remote fault, got %v", err)
	}
	viewAfterFailure, err := op.InputStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if viewAfterFailure.Generation != 2 {
		t.Fatalf("generation moved after rejected switch: %d", viewAfterFailure.Generation)
	}

	// Raw upload installs generation 3.
	uploaded := []byte("uploaded-render-input-bytes-for-go-test")
	view3, err := op.ReplaceInputContent(ctx, uploaded)
	if err != nil {
		t.Fatalf("raw upload replace: %v", err)
	}
	uploadSum := sha256.Sum256(uploaded)
	if view3.Generation != 3 || view3.SHA256 != hex.EncodeToString(uploadSum[:]) {
		t.Fatalf("upload view %+v", view3)
	}

	// The generation-1 artifact file is still openable and its envelope is
	// unchanged (v1 layout), while the store retains all three generations.
	gen1File, _, err := n.OpenArtifact(queue.Key{Tenant: "studio", ID: "go-gen1"})
	if err != nil {
		t.Fatalf("open gen1 artifact after switches: %v", err)
	}
	_ = gen1File.Close()
	if usage := n.store.Usage(); usage.InputGenerations != 3 || usage.InputGeneration != 3 {
		t.Fatalf("store usage after switches: %+v", usage)
	}
}
