package work

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"queuechisel/internal/policy"
)

type flakySource struct {
	size     int64
	failAll  bool
	failAt   map[int64]bool
	failures int
}

func (f *flakySource) Size() int64 { return f.size }

func (f *flakySource) ReadAt(p []byte, off int64) (int, error) {
	if f.failAll || f.failAt[off] {
		f.failures++
		return 0, io.ErrClosedPipe
	}
	for i := range p {
		p[i] = byte(off + int64(i))
	}
	return len(p), nil
}

func TestRenderWrapsTransientReadFailure(t *testing.T) {
	spec := Spec{Class: policy.Render, Units: 3, Effort: 256, Seed: 11}
	source := &flakySource{size: 4096, failAll: true}
	engine := New(source)
	err := engine.Run(context.Background(), spec, io.Discard, nil)
	if err == nil {
		t.Fatal("expected a read failure")
	}
	if !errors.Is(err, ErrTransientInput) {
		t.Fatalf("error is not transient: %v", err)
	}
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("underlying cause was lost: %v", err)
	}
	if source.failures != 1 {
		t.Fatalf("source failures = %d", source.failures)
	}
}

type shortSource struct{}

func (shortSource) Size() int64 { return 512 }

func (shortSource) ReadAt(p []byte, off int64) (int, error) {
	return len(p) / 2, nil
}

func TestRenderShortReadMarkedTransient(t *testing.T) {
	spec := Spec{Class: policy.Render, Units: 1, Effort: 256, Seed: 1}
	engine := New(shortSource{})
	err := engine.Run(context.Background(), spec, io.Discard, nil)
	if !errors.Is(err, ErrTransientInput) {
		t.Fatalf("short read should be transient, got %v", err)
	}
}

func TestHealthyRenderCompletesAndReports(t *testing.T) {
	spec := Spec{Class: policy.Render, Units: 4, Effort: 256, Seed: 13}
	source := &flakySource{size: 4096}
	engine := New(source)
	var out bytes.Buffer
	var last Progress
	err := engine.Run(context.Background(), spec, &out, func(p Progress) { last = p })
	if err != nil {
		t.Fatal(err)
	}
	if out.Len() != spec.Units*spec.Effort {
		t.Fatalf("payload bytes = %d", out.Len())
	}
	if last.Units != spec.Units || last.ReadBytes != uint64(spec.Units*spec.Effort) {
		t.Fatalf("progress %+v", last)
	}
}
