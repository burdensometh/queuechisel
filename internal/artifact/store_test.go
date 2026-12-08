package artifact

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

func TestSealReadAndReleaseReservation(t *testing.T) {
	store, err := New(t.TempDir(), MinQuota)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	spec := work.Spec{Class: policy.Render, Units: 16, Effort: 65536, Seed: 17}
	if _, err := store.Begin(1, spec); !errors.Is(err, ErrCapacity) {
		t.Fatalf("large artifact: %v", err)
	}
	spec.Units = 4
	stage, err := store.Begin(2, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Seal(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("unfilled stage: %v", err)
	}
	payload := make([]byte, spec.PayloadLimit())
	for i := range payload {
		payload[i] = byte(i)
	}
	if _, err := stage.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := stage.Seal(); err != nil {
		t.Fatal(err)
	}
	before := store.Usage()
	if before.Reserved != ExpectedSize(spec) || before.Published != 0 {
		t.Fatalf("before %+v", before)
	}
	record, err := stage.Publish()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := store.Open(2)
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := Inspect(f)
	closeErr := f.Close()
	if err != nil || closeErr != nil || inspection.SHA256 != record.SHA256 || inspection.Header.Spec != spec {
		t.Fatalf("read %+v: %v %v", inspection, err, closeErr)
	}
	if err := store.Drop(2); err != nil {
		t.Fatal(err)
	}
	if usage := store.Usage(); usage.Published+usage.Pending != 0 || usage.Bytes+usage.Reserved != 0 {
		t.Fatalf("retained %+v", usage)
	}
}

// A reader that is already open keeps its bytes and its quota charge after the
// artifact is retired, and blocks new openings. Only when the last reader
// closes does the space become reusable.
func TestRetiredArtifactHeldByReaderKeepsBudget(t *testing.T) {
	store, err := New(t.TempDir(), MinQuota)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	spec := work.Spec{Class: policy.Render, Units: 8, Effort: 65536, Seed: 9}
	stage, err := store.Begin(7, spec)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, spec.PayloadLimit())
	for i := range payload {
		payload[i] = byte(i)
	}
	if _, err := stage.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := stage.Seal(); err != nil {
		t.Fatal(err)
	}
	record, err := stage.Publish()
	if err != nil {
		t.Fatal(err)
	}
	size := ExpectedSize(spec)
	file, _, err := store.Open(7)
	if err != nil {
		t.Fatal(err)
	}
	// Read the first half, then retire while the download is in progress.
	first := make([]byte, size/2)
	if _, err := io.ReadFull(file, first); err != nil {
		t.Fatal(err)
	}
	if err := store.Drop(7); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Open(7); !errors.Is(err, ErrMissing) {
		t.Fatalf("retired artifact reopened: %v", err)
	}
	usage := store.Usage()
	if usage.Bytes != record.Size || usage.Bytes+usage.Reserved != size {
		t.Fatalf("retired bytes left the budget: %+v", usage)
	}
	// The rest of the original content is still available.
	rest := make([]byte, size-size/2)
	if _, err := io.ReadFull(file, rest); err != nil {
		t.Fatal(err)
	}
	if _, err := Inspect(io.MultiReader(bytes.NewReader(first), bytes.NewReader(rest))); err != nil {
		t.Fatalf("incomplete download: %v", err)
	}
	if _, err := store.Begin(8, spec); !errors.Is(err, ErrCapacity) {
		t.Fatalf("overflowed the quota while a retired artifact was held: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	usage = store.Usage()
	if usage.Bytes != 0 || usage.Published != 0 {
		t.Fatalf("space was not released after the last reader left: %+v", usage)
	}
	if _, err := store.Begin(8, spec); err != nil {
		t.Fatalf("space was not reusable: %v", err)
	}
}
