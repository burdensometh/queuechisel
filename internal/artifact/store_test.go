package artifact

import (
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
