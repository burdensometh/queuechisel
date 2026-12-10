package work

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
)

// interactiveCheckpointRounds is the cooperative cancellation and progress
// granularity inside one interactive unit.
const interactiveCheckpointRounds = 64

func runInteractive(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	var seed [24]byte
	binary.LittleEndian.PutUint64(seed[:8], spec.Seed)
	binary.LittleEndian.PutUint64(seed[8:16], uint64(spec.Units))
	binary.LittleEndian.PutUint64(seed[16:], uint64(spec.Effort))
	state := sha256.Sum256(seed[:])
	var round [48]byte
	completedUnits := 0
	completedRounds := uint64(0)
	emit := func(units int, operations uint64) {
		if report != nil {
			report(Progress{Units: units, Operations: operations, Work: operations})
		}
	}
	for unit := 0; unit < spec.Units; unit++ {
		binary.LittleEndian.PutUint64(round[32:40], uint64(unit))
		for i := 0; i < spec.Effort; i++ {
			if i%interactiveCheckpointRounds == 0 {
				if err := ctx.Err(); err != nil {
					// Iterations 0..i-1 of this unit have finished, so the
					// exact completed work is completedRounds + i.
					emit(completedUnits, completedRounds+uint64(i))
					return err
				}
				if i > 0 {
					emit(completedUnits, completedRounds+uint64(i))
				}
			}
			copy(round[:32], state[:])
			binary.LittleEndian.PutUint64(round[40:], uint64(i))
			state = sha256.Sum256(round[:])
		}
		completedUnits++
		completedRounds += uint64(spec.Effort)
		emit(completedUnits, completedRounds)
	}
	var result [40]byte
	copy(result[:32], state[:])
	binary.LittleEndian.PutUint64(result[32:], uint64(spec.Units*spec.Effort))
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeAll(output, result[:])
}
