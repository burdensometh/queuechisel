package artifact

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math/bits"
	"os"

	"queuechisel/internal/work"
)

// InputBytes is the size of the deterministic startup render input.
const InputBytes = 4 << 20

// Input is one immutable render-input generation backed by a readable file.
// A generation is never mutated after publication; replacement installs a new
// Input while existing ones stay open until the store closes.
type Input struct {
	id   work.InputIdentity
	file *os.File
}

// createInitialInput materializes the deterministic generation-1 input at
// path and reopens it for random reads. The content hash is computed while the
// bytes are written.
func createInitialInput(path string) (*Input, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	hasher := sha256.New()
	writeErr := fillInput(io.MultiWriter(file, hasher))
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return nil, err
	}
	reader, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Input{
		id: work.InputIdentity{
			Generation: 1,
			Size:       InputBytes,
			SHA256:     hex.EncodeToString(hasher.Sum(nil)),
		},
		file: reader,
	}, nil
}

// openInput opens a published generation file and attaches its identity.
func openInput(path string, id work.InputIdentity) (*Input, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Input{id: id, file: file}, nil
}

func fillInput(dst io.Writer) error {
	buf := make([]byte, 16<<10)
	state := uint64(0x823d15c281c24bd9)
	for filled := 0; filled < InputBytes; filled += len(buf) {
		for i := 0; i < len(buf); i += 8 {
			state += 0x9e3779b97f4a7c15
			x := bits.RotateLeft64(state, 19) ^ state
			binary.LittleEndian.PutUint64(buf[i:], x)
		}
		n, err := dst.Write(buf)
		if err != nil {
			return err
		}
		if n != len(buf) {
			return io.ErrShortWrite
		}
	}
	return nil
}

func (i *Input) Identity() work.InputIdentity {
	return i.id
}

func (i *Input) Generation() uint64 {
	return i.id.Generation
}

func (i *Input) Size() int64 {
	return i.id.Size
}

func (i *Input) ReadAt(p []byte, off int64) (int, error) {
	return i.file.ReadAt(p, off)
}

func (i *Input) Close() error {
	return i.file.Close()
}

var _ work.Source = (*Input)(nil)
