package artifact

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"queuechisel/internal/work"
)

func deterministicInputBytes(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := fillInput(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestInputGenerationsPinContentAndRejectBadCandidates(t *testing.T) {
	store, err := New(t.TempDir(), MinQuota)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	gen1Bytes := deterministicInputBytes(t)
	gen1Sha := sha256.Sum256(gen1Bytes)
	cur := store.CurrentInputIdentity()
	if cur.Generation != 1 || cur.Size != InputBytes || cur.SHA256 != hex.EncodeToString(gen1Sha[:]) {
		t.Fatalf("unexpected initial identity %+v", cur)
	}
	identities := store.InputIdentities()
	if len(identities) != 1 || identities[0].Generation != 1 {
		t.Fatalf("generations %+v", identities)
	}

	candidateA := bytes.Repeat([]byte{0xA5, 0x5A, 0x01, 0x02}, 25000) // 100 KiB
	pathA := filepath.Join(t.TempDir(), "candidate-a.input")
	if err := os.WriteFile(pathA, candidateA, 0o600); err != nil {
		t.Fatal(err)
	}
	id2, err := store.ReplaceInputPath(pathA, 0)
	if err != nil {
		t.Fatal(err)
	}
	shaA := sha256.Sum256(candidateA)
	if id2.Generation != 2 || id2.Size != int64(len(candidateA)) || id2.SHA256 != hex.EncodeToString(shaA[:]) {
		t.Fatalf("replacement identity %+v", id2)
	}
	if got := store.CurrentInputIdentity(); got != id2 {
		t.Fatalf("current did not advance: %+v vs %+v", got, id2)
	}
	if gens := store.InputIdentities(); len(gens) != 2 || gens[0].Generation != 1 || gens[1].Generation != 2 {
		t.Fatalf("generations after replace: %+v", gens)
	}

	// The generation-1 source still serves the original deterministic bytes.
	src1, err := store.ResolveInput(&cur)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 64)
	if _, err := src1.ReadAt(got, 12345); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, gen1Bytes[12345:12345+64]) {
		t.Fatal("pinned generation 1 read returned different content")
	}
	src2, err := store.ResolveInput(&id2)
	if err != nil {
		t.Fatal(err)
	}
	if src2.Size() != int64(len(candidateA)) {
		t.Fatalf("gen2 size %d", src2.Size())
	}
	if _, err := src2.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, candidateA[:64]) {
		t.Fatal("generation 2 read returned different content")
	}

	// Missing path and directories are rejected without moving the pointer.
	if _, err := store.ReplaceInputPath(filepath.Join(t.TempDir(), "missing"), 0); err == nil {
		t.Fatal("missing candidate was accepted")
	}
	if _, err := store.ReplaceInputPath(t.TempDir(), 0); err == nil {
		t.Fatal("directory candidate was accepted")
	}
	if got := store.CurrentInputIdentity(); got.Generation != 2 {
		t.Fatalf("current moved after failed replacement: %+v", got)
	}

	// Optimistic generation guard.
	if _, err := store.ReplaceInputPath(pathA, 1); !errors.Is(err, ErrInputConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
	if got := store.CurrentInputIdentity(); got.Generation != 2 {
		t.Fatalf("current moved after conflict: %+v", got)
	}

	// Streamed uploads create the next generation.
	candidateC := make([]byte, 4096)
	for i := range candidateC {
		candidateC[i] = byte(i * 7)
	}
	id3, err := store.ReplaceInputReader(bytes.NewReader(candidateC), 0)
	if err != nil {
		t.Fatal(err)
	}
	if id3.Generation != 3 {
		t.Fatalf("upload generation %d", id3.Generation)
	}
	usage := store.Usage()
	if usage.InputGeneration != 3 || usage.InputSHA256 != id3.SHA256 ||
		usage.InputBytes != int64(len(candidateC)) || usage.InputGenerations != 3 {
		t.Fatalf("usage %+v", usage)
	}

	// Resolving an unknown generation is an error; nil identity is a nil source.
	if _, err := store.ResolveInput(&work.InputIdentity{Generation: 99, SHA256: "x"}); err == nil {
		t.Fatal("unknown generation resolved")
	}
	srcNil, err := store.ResolveInput(nil)
	if err != nil || srcNil != nil {
		t.Fatalf("nil identity should resolve to nil source, got %v %v", srcNil, err)
	}
}

func TestPinnedSourceReadsSurviveConcurrentReplacements(t *testing.T) {
	store, err := New(t.TempDir(), MinQuota)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	gen1 := store.CurrentInputIdentity()
	original := deterministicInputBytes(t)
	src, err := store.ResolveInput(&gen1)
	if err != nil {
		t.Fatal(err)
	}

	const readers = 8
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				off := int64((seed*7919 + i*131) % (len(original) - len(buf)))
				if _, err := src.ReadAt(buf, off); err != nil {
					t.Errorf("pinned read: %v", err)
					return
				}
				if !bytes.Equal(buf, original[off:off+int64(len(buf))]) {
					t.Errorf("pinned generation content changed under replacement")
					return
				}
			}
		}(r)
	}

	for g := 2; g <= 6; g++ {
		candidate := bytes.Repeat([]byte{byte(g)}, 64<<10)
		path := filepath.Join(t.TempDir(), fmt.Sprintf("c%d.input", g))
		if err := os.WriteFile(path, candidate, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReplaceInputPath(path, 0); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	if got := store.CurrentInputIdentity().Generation; got != 6 {
		t.Fatalf("final generation %d", got)
	}
}

func TestNewWithRenderInputUsesCandidateAsGenerationOne(t *testing.T) {
	candidate := []byte("prepared-render-input-content-for-x09")
	path := filepath.Join(t.TempDir(), "prepared.input")
	if err := os.WriteFile(path, candidate, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := NewWithRenderInput(t.TempDir(), MinQuota, path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cur := store.CurrentInputIdentity()
	sum := sha256.Sum256(candidate)
	if cur.Generation != 1 || cur.Size != int64(len(candidate)) || cur.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("startup input identity %+v", cur)
	}
	src, err := store.ResolveInput(&cur)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(candidate))
	if _, err := src.ReadAt(got, 0); err != nil || !bytes.Equal(got, candidate) {
		t.Fatalf("startup candidate not readable: %v", err)
	}
}
