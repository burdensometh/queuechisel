package work

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"queuechisel/internal/policy"
)

func TestProgressCompletedWorkAndValidation(t *testing.T) {
	halfCPU := Spec{Class: policy.Interactive, Units: 1, Effort: 64}
	cases := []struct {
		name     string
		spec     Spec
		progress Progress
		valid    bool
		done     uint64
		total    uint64
	}{
		{"zero", halfCPU, Progress{}, true, 0, 64},
		{"whole unit legacy shape", Spec{Class: policy.Interactive, Units: 2, Effort: 32},
			Progress{Units: 2, Operations: 64}, true, 64, 64},
		{"half of one unit via operations", halfCPU,
			Progress{Units: 0, Operations: 32}, true, 32, 64},
		{"half of one unit via work", halfCPU,
			Progress{Units: 0, Operations: 32, Work: 32}, true, 32, 64},
		{"full single unit", halfCPU,
			Progress{Units: 1, Operations: 64, Work: 64}, true, 64, 64},
		{"operations beyond unit", halfCPU,
			Progress{Units: 0, Operations: 65}, false, 0, 64},
		{"final snapshot short", Spec{Class: policy.Scan, Units: 2, Effort: 256},
			Progress{Units: 2, Operations: 500}, false, 500, 512},
		{"render whole blocks", Spec{Class: policy.Render, Units: 12, Effort: 4096},
			Progress{Units: 12, Operations: 12, ReadBytes: 49152, WroteBytes: 49152}, true, 49152, 49152},
		{"render block read ahead half masked", Spec{Class: policy.Render, Units: 1, Effort: 8192},
			Progress{Units: 0, Operations: 0, ReadBytes: 8192, WroteBytes: 0, Work: 4096}, true, 4096, 8192},
		{"render wrote mismatch", Spec{Class: policy.Render, Units: 1, Effort: 4096},
			Progress{Units: 1, Operations: 1, ReadBytes: 4096, WroteBytes: 3000}, false, 0, 4096},
		{"negative units", halfCPU, Progress{Units: -1}, false, 0, 64},
		{"units beyond spec", halfCPU, Progress{Units: 2, Operations: 128}, false, 0, 64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.progress.ValidFor(tc.spec); got != tc.valid {
				t.Fatalf("ValidFor=%v, want %v (progress=%+v)", got, tc.valid, tc.progress)
			}
			if got := tc.spec.WorkTotal(); got != tc.total {
				t.Fatalf("WorkTotal=%d want %d", got, tc.total)
			}
			if tc.valid {
				if got := tc.progress.CompletedWork(tc.spec); got != tc.done {
					t.Fatalf("CompletedWork=%d want %d", got, tc.done)
				}
			}
		})
	}
}

// TestInteractiveReportsExactPartialWorkOnCancel verifies that cancellation
// observed at a checkpoint is preceded by a progress report naming the exact
// rounds completed inside the unit in flight.
func TestInteractiveReportsExactPartialWorkOnCancel(t *testing.T) {
	exec := New(nil)
	spec := Spec{Class: policy.Interactive, Units: 1, Effort: 4096, Seed: 7}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var reports []Progress
	var last Progress
	report := func(p Progress) {
		reports = append(reports, p)
		last = p
		if p.Operations >= 64 {
			cancel()
		}
	}
	err := exec.Run(ctx, spec, io.Discard, report)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v, want context.Canceled", err)
	}
	if len(reports) == 0 {
		t.Fatal("no progress reports")
	}
	for _, p := range reports {
		if !p.ValidFor(spec) {
			t.Fatalf("invalid report %+v", p)
		}
	}
	// Cancel is requested from the first 64-round checkpoint report; the next
	// checkpoint at 128 rounds observes it and reports exactly 128 done.
	if last.Units != 0 || last.Operations != 128 || last.Work != 128 {
		t.Fatalf("final partial report %+v, want Units=0 Operations=128 Work=128", last)
	}
}

// TestRenderReportsPartialBlockBytesOnCancel mirrors the interactive case at
// the 4096-byte mask checkpoints for an 12288-byte block.
func TestRenderReportsPartialBlockBytesOnCancel(t *testing.T) {
	source := &memSource{data: make([]byte, 64<<10)}
	exec := New(source)
	spec := Spec{Class: policy.Render, Units: 1, Effort: 12288, Seed: 3}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var last Progress
	report := func(p Progress) {
		last = p
		if p.Work >= 4096 {
			cancel()
		}
	}
	err := exec.Run(ctx, spec, io.Discard, report)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v, want context.Canceled", err)
	}
	if !last.ValidFor(spec) {
		t.Fatalf("last report invalid: %+v", last)
	}
	// Cancel requested at the 4096-byte checkpoint; observed at 8192. The
	// block was read (12288 bytes) but not written.
	if last.Units != 0 || last.ReadBytes != 12288 || last.WroteBytes != 0 || last.Work != 8192 {
		t.Fatalf("final render partial report %+v", last)
	}
}

// TestFullRunsReportCompleteProgress keeps the whole-unit reporting contract
// used by the public smoke check.
func TestFullRunsReportCompleteProgress(t *testing.T) {
	exec := New(nil)
	spec := Spec{Class: policy.Interactive, Units: 2, Effort: 31, Seed: 47}
	var buf bytes.Buffer
	var last Progress
	if err := exec.Run(context.Background(), spec, &buf, func(p Progress) { last = p }); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 40 {
		t.Fatalf("interactive result length=%d, want 40", buf.Len())
	}
	if last != (Progress{Units: 2, Operations: 62, Work: 62}) {
		t.Fatalf("final progress %+v", last)
	}
}

type memSource struct {
	data []byte
}

func (m *memSource) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || int(off) >= len(m.data) {
		return 0, io.EOF
	}
	n := copy(p, m.data[off:])
	return n, nil
}

func (m *memSource) Size() int64 { return int64(len(m.data)) }
