package artifact

import (
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"os"
)

type Input struct {
	file *os.File
	size int64
}

func createInput(path string) (*Input, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	writeErr := fillInput(file)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return nil, err
	}
	reader, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Input{file: reader, size: InputBytes}, nil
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

func (i *Input) Size() int64 {
	return i.size
}

func (i *Input) ReadAt(p []byte, off int64) (int, error) {
	return i.file.ReadAt(p, off)
}

func (i *Input) Close() error {
	return i.file.Close()
}
