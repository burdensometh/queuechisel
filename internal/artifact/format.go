package artifact

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

const (
	headerSize  = 40
	trailerSize = sha256.Size
	Version     = 1
)

var magic = [4]byte{'Q', 'C', 'H', 'A'}

func ExpectedSize(spec work.Spec) int64 {
	return spec.PayloadLimit() + headerSize + trailerSize
}

type Header struct {
	Serial  uint64    `json:"serial"`
	Spec    work.Spec `json:"spec"`
	Payload int64     `json:"payload"`
}

type Inspection struct {
	Header        Header `json:"header"`
	Bytes         int64  `json:"bytes"`
	SHA256        string `json:"sha256"`
	PayloadSHA256 string `json:"payload_sha256"`
}

func classCode(class policy.Class) byte {
	switch class {
	case policy.Interactive:
		return 1
	case policy.Scan:
		return 2
	case policy.Render:
		return 3
	default:
		return 0
	}
}

func fromCode(code byte) policy.Class {
	switch code {
	case 1:
		return policy.Interactive
	case 2:
		return policy.Scan
	case 3:
		return policy.Render
	default:
		return ""
	}
}

func encode(serial uint64, spec work.Spec) [headerSize]byte {
	var header [headerSize]byte
	copy(header[:4], magic[:])
	header[4] = Version
	header[5] = classCode(spec.Class)
	binary.LittleEndian.PutUint64(header[8:], serial)
	binary.LittleEndian.PutUint32(header[16:], uint32(spec.Units))
	binary.LittleEndian.PutUint32(header[20:], uint32(spec.Effort))
	binary.LittleEndian.PutUint64(header[24:], spec.Seed)
	binary.LittleEndian.PutUint64(header[32:], uint64(spec.PayloadLimit()))
	return header
}

func ReadHeader(r io.Reader) (Header, error) {
	var b [headerSize]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return Header{}, fmt.Errorf("read artifact header: %w", err)
	}
	if !bytes.Equal(b[:4], magic[:]) || b[4] != Version {
		return Header{}, errors.New("unknown artifact format")
	}
	if b[6] != 0 || b[7] != 0 {
		return Header{}, errors.New("reserved header bytes must be zero")
	}
	header := Header{
		Serial: binary.LittleEndian.Uint64(b[8:]),
		Spec: work.Spec{
			Class:  fromCode(b[5]),
			Units:  int(binary.LittleEndian.Uint32(b[16:])),
			Effort: int(binary.LittleEndian.Uint32(b[20:])),
			Seed:   binary.LittleEndian.Uint64(b[24:]),
		},
		Payload: int64(binary.LittleEndian.Uint64(b[32:])),
	}
	if header.Serial == 0 {
		return Header{}, errors.New("artifact has no serial")
	}
	if err := header.Spec.Validate(); err != nil {
		return Header{}, fmt.Errorf("invalid artifact work descriptor: %w", err)
	}
	if header.Payload != header.Spec.PayloadLimit() {
		return Header{}, errors.New("artifact payload size disagrees with work descriptor")
	}
	return header, nil
}

func Inspect(reader io.Reader) (Inspection, error) {
	full := sha256.New()
	r := io.TeeReader(reader, full)
	header, err := ReadHeader(r)
	if err != nil {
		return Inspection{}, err
	}
	content := sha256.New()
	if _, err := io.CopyN(content, r, header.Payload); err != nil {
		return Inspection{}, fmt.Errorf("read artifact payload: %w", err)
	}
	var trailer [trailerSize]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return Inspection{}, fmt.Errorf("read payload digest: %w", err)
	}
	if !bytes.Equal(content.Sum(nil), trailer[:]) {
		return Inspection{}, errors.New("payload digest mismatch")
	}
	var excess [1]byte
	if n, err := io.ReadFull(r, excess[:]); n != 0 || !errors.Is(err, io.EOF) {
		return Inspection{}, errors.New("artifact has invalid trailing data")
	}
	return Inspection{
		Header: header, Bytes: header.Payload + headerSize + trailerSize,
		SHA256: hex.EncodeToString(full.Sum(nil)), PayloadSHA256: hex.EncodeToString(trailer[:]),
	}, nil
}
