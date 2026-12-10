package artifact

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"

	"queuechisel/internal/work"
)

// ErrInputConflict marks an optimistic replacement whose expected generation
// no longer matches the installed current generation.
var ErrInputConflict = errors.New("render input generation conflict")

// InputConflictError reports the expected and actual current generations.
type InputConflictError struct {
	Expected uint64
	Current  uint64
}

func (e *InputConflictError) Error() string {
	return fmt.Sprintf("%s: expected generation %d, current is %d", ErrInputConflict, e.Expected, e.Current)
}

func (e *InputConflictError) Unwrap() error { return ErrInputConflict }

// InputRegistry keeps every installed render-input generation alive for the
// lifetime of the process. A replacement is ingested completely (streamed
// through a SHA-256 hash into a private immutable file) and only published to
// the current pointer once the whole candidate has been read and persisted.
// Failed ingestions leave the previous generation and all pinned readers
// untouched.
type InputRegistry struct {
	replaceMu sync.Mutex
	mu        sync.RWMutex
	dir       string
	current   *Input
	gens      map[uint64]*Input
	closed    bool
}

func newInputRegistry(dir string) (*InputRegistry, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &InputRegistry{dir: dir, gens: make(map[uint64]*Input)}, nil
}

// addInitial registers the generation-1 input created with the node.
func (r *InputRegistry) addInitial(in *Input) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gens[in.Generation()] = in
	r.current = in
}

// Current returns the active generation. It is nil after Close.
func (r *InputRegistry) Current() *Input {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.current
}

// CurrentIdentity returns the active generation identity (zero value when
// none is installed or the registry is closed).
func (r *InputRegistry) CurrentIdentity() work.InputIdentity {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.current == nil {
		return work.InputIdentity{}
	}
	return r.current.id
}

// Identities returns all installed generations in generation order.
func (r *InputRegistry) Identities() []work.InputIdentity {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]work.InputIdentity, 0, len(r.gens))
	for _, in := range r.gens {
		out = append(out, in.id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Generation < out[j].Generation })
	return out
}

// Resolve returns the immutable source for a job's pinned generation. A nil
// identity yields a nil source (non-render classes never use the input).
func (r *InputRegistry) Resolve(id *work.InputIdentity) (work.Source, error) {
	if id == nil {
		return nil, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, os.ErrClosed
	}
	in, ok := r.gens[id.Generation]
	if !ok {
		return nil, fmt.Errorf("render input generation %d is no longer retained", id.Generation)
	}
	return in, nil
}

// ReplaceFromPath validates and installs a regular file from the local file
// system as the next generation. expected, when non-zero, must equal the
// current generation.
func (r *InputRegistry) ReplaceFromPath(path string, expected uint64) (work.InputIdentity, error) {
	r.replaceMu.Lock()
	defer r.replaceMu.Unlock()
	info, err := os.Stat(path)
	if err != nil {
		return work.InputIdentity{}, fmt.Errorf("stat candidate render input: %w", err)
	}
	if !info.Mode().IsRegular() {
		return work.InputIdentity{}, fmt.Errorf("candidate render input %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return work.InputIdentity{}, fmt.Errorf("open candidate render input: %w", err)
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil {
		return work.InputIdentity{}, fmt.Errorf("stat candidate render input: %w", err)
	} else if !opened.Mode().IsRegular() {
		return work.InputIdentity{}, fmt.Errorf("candidate render input %q is not a regular file", path)
	}
	return r.ingest(f, 0, expected)
}

// ReplaceFromReader validates and installs an uploaded candidate stream.
func (r *InputRegistry) ReplaceFromReader(src io.Reader, expected uint64) (work.InputIdentity, error) {
	r.replaceMu.Lock()
	defer r.replaceMu.Unlock()
	return r.ingest(src, 0, expected)
}

// InstallInitialPath ingests a prepared file as generation 1, used when the
// node is started with an explicit render-input path.
func (r *InputRegistry) InstallInitialPath(path string) (work.InputIdentity, error) {
	r.replaceMu.Lock()
	defer r.replaceMu.Unlock()
	info, err := os.Stat(path)
	if err != nil {
		return work.InputIdentity{}, fmt.Errorf("stat startup render input: %w", err)
	}
	if !info.Mode().IsRegular() {
		return work.InputIdentity{}, fmt.Errorf("startup render input %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return work.InputIdentity{}, fmt.Errorf("open startup render input: %w", err)
	}
	defer f.Close()
	return r.ingest(f, 1, 0)
}

// ingest streams the candidate to a private temporary file while hashing it,
// then atomically publishes it as a new generation. Every read error aborts
// before the registry is touched.
func (r *InputRegistry) ingest(src io.Reader, declaredGen, expected uint64) (work.InputIdentity, error) {
	tmp, err := os.CreateTemp(r.dir, ".input-*")
	if err != nil {
		return work.InputIdentity{}, err
	}
	tmpName := tmp.Name()
	cleanupTemp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	hasher := sha256.New()
	var size int64
	buf := make([]byte, 1<<20)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			if _, writeErr := tmp.Write(buf[:n]); writeErr != nil {
				cleanupTemp()
				return work.InputIdentity{}, fmt.Errorf("stage candidate render input: %w", writeErr)
			}
			hasher.Write(buf[:n])
			size += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			cleanupTemp()
			return work.InputIdentity{}, fmt.Errorf("read candidate render input completely: %w", readErr)
		}
	}
	if err := tmp.Sync(); err != nil {
		cleanupTemp()
		return work.InputIdentity{}, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return work.InputIdentity{}, err
	}
	digest := hex.EncodeToString(hasher.Sum(nil))

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		_ = os.Remove(tmpName)
		return work.InputIdentity{}, os.ErrClosed
	}
	gen := declaredGen
	if gen == 0 {
		if r.current == nil {
			_ = os.Remove(tmpName)
			return work.InputIdentity{}, errors.New("no current render input generation")
		}
		gen = r.current.id.Generation + 1
		if expected != 0 && expected != r.current.id.Generation {
			_ = os.Remove(tmpName)
			return work.InputIdentity{}, &InputConflictError{Expected: expected, Current: r.current.id.Generation}
		}
	} else if expected != 0 && r.current != nil && expected != r.current.id.Generation {
		_ = os.Remove(tmpName)
		return work.InputIdentity{}, &InputConflictError{Expected: expected, Current: r.current.id.Generation}
	}
	id := work.InputIdentity{Generation: gen, Size: size, SHA256: digest}
	finalName := fmt.Sprintf("g%d-%s.input", gen, digest[:16])
	finalPath := fmt.Sprintf("%s/%s", r.dir, finalName)
	if err := os.Rename(tmpName, finalPath); err != nil {
		return work.InputIdentity{}, err
	}
	in, err := openInput(finalPath, id)
	if err != nil {
		_ = os.Remove(finalPath)
		return work.InputIdentity{}, err
	}
	if old, exists := r.gens[gen]; exists && old != nil {
		// Replacing an explicitly declared generation is only used for the
		// initial install on an empty registry; close any stale handle.
		_ = old.Close()
	}
	r.gens[gen] = in
	r.current = in
	return id, nil
}

func (r *InputRegistry) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	inputs := make([]*Input, 0, len(r.gens))
	for _, in := range r.gens {
		inputs = append(inputs, in)
	}
	r.current = nil
	r.mu.Unlock()
	var failures []error
	for _, in := range inputs {
		failures = append(failures, in.Close())
	}
	return errors.Join(failures...)
}
