package work

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ErrTransientInput marks a render input read failure that may succeed on retry.
var ErrTransientInput = errors.New("transient render input read failure")

func (e Executor) runRender(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	n := spec.Effort
	block := make([]byte, n)
	windows := uint64(e.source.Size() / int64(n))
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
			return fmt.Errorf("read render input unit %d: %w: %w", unit, ErrTransientInput, err)
		}
		if err := mask(ctx, block, spec.Seed, uint64(unit)); err != nil {
			return err
		}
		if err := writeAll(output, block); err != nil {
			return fmt.Errorf("write render unit %d: %w", unit, err)
		}
		if report != nil {
			count := uint64((unit + 1) * n)
			report(Progress{Units: unit + 1, Operations: uint64(unit + 1), ReadBytes: count, WroteBytes: count})
		}
	}
	return ctx.Err()
}

func mask(ctx context.Context, block []byte, seed, unit uint64) error {
	state := seed ^ (unit * step)
	for i := 0; i < len(block); i += 8 {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		state += step
		word := sampleAt(state, unit)
		v := binary.LittleEndian.Uint64(block[i:])
		binary.LittleEndian.PutUint64(block[i:], v^word)
	}
	return nil
}
