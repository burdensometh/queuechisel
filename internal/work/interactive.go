package work

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
)

func runInteractive(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	var seed [24]byte
	binary.LittleEndian.PutUint64(seed[:8], spec.Seed)
	binary.LittleEndian.PutUint64(seed[8:16], uint64(spec.Units))
	binary.LittleEndian.PutUint64(seed[16:], uint64(spec.Effort))
	state := sha256.Sum256(seed[:])
	var round [48]byte
	for unit := 0; unit < spec.Units; unit++ {
		binary.LittleEndian.PutUint64(round[32:40], uint64(unit))
		for i := 0; i < spec.Effort; i++ {
			if i%256 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			copy(round[:32], state[:])
			binary.LittleEndian.PutUint64(round[40:], uint64(i))
			state = sha256.Sum256(round[:])
		}
		if report != nil {
			report(Progress{Units: unit + 1, Operations: uint64((unit + 1) * spec.Effort)})
		}
	}
	var result [40]byte
	copy(result[:32], state[:])
	binary.LittleEndian.PutUint64(result[32:], uint64(spec.Units*spec.Effort))
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeAll(output, result[:])
}
