package artifact

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"queuechisel/internal/work"
)

const MinQuota = 1 << 20
const MaxQuota = 4 << 30

var ErrMissing = errors.New("artifact does not exist")
var ErrCapacity = errors.New("artifact capacity exhausted")

type Recorded struct {
	Size   int64               `json:"size"`
	SHA256 string              `json:"sha256"`
	Input  *work.InputIdentity `json:"input,omitempty"`
}

type Usage struct {
	Limit            int64  `json:"limit"`
	Pending          int    `json:"pending"`
	Reserved         int64  `json:"reserved"`
	Published        int    `json:"published"`
	Bytes            int64  `json:"bytes"`
	InputBytes       int64  `json:"input_bytes"`
	InputGeneration  uint64 `json:"input_generation,omitempty"`
	InputSHA256      string `json:"input_sha256,omitempty"`
	InputGenerations int    `json:"input_generations,omitempty"`
}

type Store struct {
	mu        sync.Mutex
	dir       string
	inputs    *InputRegistry
	quota     int64
	reserved  int64
	bytes     int64
	pending   map[uint64]*Stage
	published map[uint64]Recorded
	closed    bool
}

func New(parent string, quota int64) (*Store, error) {
	return newStore(parent, quota, "")
}

// NewWithRenderInput starts the node with a prepared candidate as generation 1
// instead of the deterministic built-in input.
func NewWithRenderInput(parent string, quota int64, initialPath string) (*Store, error) {
	return newStore(parent, quota, initialPath)
}

func newStore(parent string, quota int64, initialPath string) (*Store, error) {
	if quota < MinQuota || quota > MaxQuota {
		return nil, fmt.Errorf("artifact limit must be between %d and %d bytes", MinQuota, MaxQuota)
	}
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return nil, err
	}
	path, err := os.MkdirTemp(parent, "queuechisel-")
	if err != nil {
		return nil, err
	}
	inputs, err := newInputRegistry(filepath.Join(path, "inputs"))
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(path))
	}
	if initialPath == "" {
		input, err := createInitialInput(filepath.Join(path, "render.input"))
		if err != nil {
			return nil, errors.Join(err, os.RemoveAll(path))
		}
		inputs.addInitial(input)
	} else if _, err := inputs.InstallInitialPath(initialPath); err != nil {
		return nil, errors.Join(err, inputs.Close(), os.RemoveAll(path))
	}
	return &Store{
		dir: path, inputs: inputs, quota: quota,
		pending: make(map[uint64]*Stage), published: make(map[uint64]Recorded),
	}, nil
}

// Input returns the current render input source.
func (s *Store) Input() work.Source {
	return s.inputs.Current()
}

// Inputs exposes the generation registry used for acceptance pinning and
// online replacement.
func (s *Store) Inputs() *InputRegistry {
	return s.inputs
}

func (s *Store) CurrentInputIdentity() work.InputIdentity {
	return s.inputs.CurrentIdentity()
}

func (s *Store) InputIdentities() []work.InputIdentity {
	return s.inputs.Identities()
}

func (s *Store) ReplaceInputPath(path string, expected uint64) (work.InputIdentity, error) {
	return s.inputs.ReplaceFromPath(path, expected)
}

func (s *Store) ReplaceInputReader(r io.Reader, expected uint64) (work.InputIdentity, error) {
	return s.inputs.ReplaceFromReader(r, expected)
}

// ResolveInput returns the source pinned to a job's acceptance generation.
func (s *Store) ResolveInput(id *work.InputIdentity) (work.Source, error) {
	return s.inputs.Resolve(id)
}

func (s *Store) Directory() string {
	return s.dir
}

func (s *Store) finalPath(serial uint64) string {
	return filepath.Join(s.dir, strconv.FormatUint(serial, 10)+".qca")
}

func (s *Store) Begin(serial uint64, spec work.Spec) (*Stage, error) {
	return s.begin(serial, spec, nil)
}

// BeginPinned stages an artifact for a job bound to a specific render-input
// generation. The identity is recorded in the sealed artifact record so the
// download and receipt can name the exact input the worker read.
func (s *Store) BeginPinned(serial uint64, spec work.Spec, input *work.InputIdentity) (*Stage, error) {
	return s.begin(serial, spec, input)
}

func (s *Store) begin(serial uint64, spec work.Spec, input *work.InputIdentity) (*Stage, error) {
	if serial == 0 {
		return nil, errors.New("cannot stage an unnumbered job")
	}
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	size := spec.PayloadLimit() + headerSize + trailerSize
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, os.ErrClosed
	}
	if s.pending[serial] != nil || s.published[serial].Size != 0 {
		return nil, errors.New("artifact serial already in use")
	}
	if size > s.quota-s.bytes-s.reserved {
		return nil, ErrCapacity
	}
	file, err := os.CreateTemp(s.dir, ".pending-")
	if err != nil {
		return nil, err
	}
	stage, err := newStage(s, serial, spec, file, input)
	if err != nil {
		return nil, errors.Join(err, file.Close(), os.Remove(file.Name()))
	}
	s.pending[serial] = stage
	s.reserved += stage.capacity
	return stage, nil
}

func (s *Store) publish(stage *Stage) (Recorded, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Recorded{}, os.ErrClosed
	}
	if s.pending[stage.serial] != stage {
		return Recorded{}, errors.New("stage is no longer reserved")
	}
	if err := os.Rename(stage.file.Name(), s.finalPath(stage.serial)); err != nil {
		return Recorded{}, err
	}
	delete(s.pending, stage.serial)
	s.reserved -= stage.capacity
	s.bytes += stage.record.Size
	s.published[stage.serial] = stage.record
	return stage.record, nil
}

func (s *Store) discard(stage *Stage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending[stage.serial] != stage {
		return nil
	}
	if err := os.Remove(stage.file.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	delete(s.pending, stage.serial)
	s.reserved -= stage.capacity
	return nil
}

func (s *Store) Drop(serial uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	meta, ok := s.published[serial]
	if !ok {
		return nil
	}
	if err := os.Remove(s.finalPath(serial)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	delete(s.published, serial)
	s.bytes -= meta.Size
	return nil
}

func (s *Store) Open(serial uint64) (*os.File, Recorded, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, Recorded{}, os.ErrClosed
	}
	meta, ok := s.published[serial]
	if !ok {
		return nil, Recorded{}, ErrMissing
	}
	file, err := os.Open(s.finalPath(serial))
	if err != nil {
		return nil, Recorded{}, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, Recorded{}, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() || info.Size() != meta.Size {
		err := fmt.Errorf("published artifact size changed: expected %d bytes, found %d", meta.Size, info.Size())
		return nil, Recorded{}, errors.Join(err, file.Close())
	}
	return file, meta, nil
}

func (s *Store) Usage() Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	usage := Usage{
		Limit: s.quota, Pending: len(s.pending), Reserved: s.reserved,
		Published: len(s.published), Bytes: s.bytes,
		InputGenerations: len(s.inputs.Identities()),
	}
	if cur := s.inputs.CurrentIdentity(); cur.Generation != 0 {
		usage.InputBytes = cur.Size
		usage.InputGeneration = cur.Generation
		usage.InputSHA256 = cur.SHA256
	}
	return usage
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	stages := make([]*Stage, 0, len(s.pending))
	for _, stage := range s.pending {
		stages = append(stages, stage)
	}
	s.mu.Unlock()
	var failures []error
	for _, stage := range stages {
		failures = append(failures, stage.Abort())
	}
	return errors.Join(append(failures, s.inputs.Close())...)
}

var _ io.ReaderAt = (*Input)(nil)
