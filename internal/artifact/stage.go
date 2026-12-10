package artifact

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"os"
	"queuechisel/internal/work"
	"sync"
)

type Stage struct {
	mu        sync.Mutex
	store     *Store
	file      *os.File
	serial    uint64
	limit     int64
	capacity  int64
	written   int64
	full      hash.Hash
	payload   hash.Hash
	record    Recorded
	input     *work.InputIdentity
	sealed    bool
	closed    bool
	committed bool
}

func newStage(store *Store, serial uint64, spec work.Spec, file *os.File, input *work.InputIdentity) (*Stage, error) {
	size := spec.PayloadLimit()
	stage := &Stage{
		store: store, file: file, serial: serial, limit: size,
		capacity: size + headerSize + trailerSize, full: sha256.New(), payload: sha256.New(),
		input: input,
	}
	header := encode(serial, spec)
	if _, err := stage.append(header[:]); err != nil {
		return nil, err
	}
	return stage, nil
}

func (s *Stage) append(p []byte) (int, error) {
	n, err := s.file.Write(p)
	if n > 0 {
		s.full.Write(p[:n])
	}
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (s *Stage) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, os.ErrClosed
	}
	if int64(len(p)) > s.limit-s.written {
		return 0, errors.New("result exceeds its declared payload")
	}
	n, err := s.append(p)
	s.payload.Write(p[:n])
	s.written += int64(n)
	return n, err
}

func (s *Stage) Seal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return nil
	}
	if s.closed {
		return os.ErrClosed
	}
	if s.written != s.limit {
		return io.ErrUnexpectedEOF
	}
	if _, err := s.append(s.payload.Sum(nil)); err != nil {
		s.closed = true
		return errors.Join(err, s.file.Close())
	}
	syncErr := s.file.Sync()
	closeErr := s.file.Close()
	s.closed = true
	if err := errors.Join(syncErr, closeErr); err != nil {
		return err
	}
	s.record = Recorded{Size: s.capacity, SHA256: hex.EncodeToString(s.full.Sum(nil))}
	if s.input != nil {
		identity := *s.input
		s.record.Input = &identity
	}
	s.sealed = true
	return nil
}

func (s *Stage) Publish() (Recorded, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.sealed {
		return Recorded{}, errors.New("artifact must be sealed before publication")
	}
	if s.committed {
		return s.record, nil
	}
	record, err := s.store.publish(s)
	if err != nil {
		return Recorded{}, err
	}
	s.committed = true
	return record, nil
}

func (s *Stage) Abort() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return nil
	}
	var closeErr error
	if !s.closed {
		s.closed = true
		closeErr = s.file.Close()
	}
	return errors.Join(closeErr, s.store.discard(s))
}
