package work

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
)

// maskCheckpointBytes is the cooperative cancellation and progress
// granularity while transforming one render block.
const maskCheckpointBytes = 4096

func (e Executor) runRender(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	n := spec.Effort
	block := make([]byte, n)
	windows := uint64(e.source.Size() / int64(n))
	var completedUnits uint64
	blockBytes := func(units uint64) uint64 { return units * uint64(n) }
	emit := func(units int, readBytes, wroteBytes, work uint64) {
		if report != nil {
			report(Progress{
				Units:      units,
				Operations: uint64(units),
				ReadBytes:  readBytes,
				WroteBytes: wroteBytes,
				Work:       work,
			})
		}
	}
	for unit := 0; unit < spec.Units; unit++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := (spec.Seed%windows + uint64(unit)%windows) % windows
		at := int64(index) * int64(n)
		got, err := e.source.ReadAt(block, at)
		if err != nil || got != n {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("read render input unit %d: %w", unit, err)
		}
		// The whole current block has been read; nothing of it is written yet.
		readTotal := blockBytes(completedUnits) + uint64(n)
		wroteTotal := blockBytes(completedUnits)
		workBase := blockBytes(completedUnits)
		state := spec.Seed ^ (uint64(unit) * step)
		for i := 0; i < len(block); i += 8 {
			if i%maskCheckpointBytes == 0 {
				if err := ctx.Err(); err != nil {
					// Exactly i bytes of the current block have been masked.
					emit(int(completedUnits), readTotal, wroteTotal, workBase+uint64(i))
					return err
				}
				if i > 0 {
					emit(int(completedUnits), readTotal, wroteTotal, workBase+uint64(i))
				}
			}
			state += step
			word := sampleAt(state, uint64(unit))
			v := binary.LittleEndian.Uint64(block[i:])
			binary.LittleEndian.PutUint64(block[i:], v^word)
		}
		if err := ctx.Err(); err != nil {
			// The block transform finished but cancellation landed before the
			// write: the computation is real work and stays billable.
			emit(int(completedUnits), readTotal, wroteTotal, workBase+uint64(n))
			return err
		}
		if err := writeAll(output, block); err != nil {
			return fmt.Errorf("write render unit %d: %w", unit, err)
		}
		completedUnits++
		done := blockBytes(completedUnits)
		emit(int(completedUnits), done, done, done)
	}
	return ctx.Err()
}
