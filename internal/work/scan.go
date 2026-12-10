package work

import (
	"context"
	"encoding/binary"
	"io"
	"math/bits"
)

const step uint64 = 0x9e3779b97f4a7c15

// scanCheckpointSamples is the cooperative cancellation and progress
// granularity inside one scan unit.
const scanCheckpointSamples = 256

type reduction struct {
	Count uint64
	Sum   uint64
	Xor   uint64
	Min   uint64
	Max   uint64
	Check uint64
}

func sampleAt(seed, i uint64) uint64 {
	x := seed + step*(i+1)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (r *reduction) add(x uint64) {
	if r.Count == 0 {
		r.Min, r.Max = x, x
	} else {
		r.Min = min(x, r.Min)
		r.Max = max(x, r.Max)
	}
	r.Count++
	r.Sum += x
	r.Xor ^= x
	r.Check = bits.RotateLeft64(r.Check, 7) ^ x ^ r.Count
}

func (r reduction) bytes() [48]byte {
	var result [48]byte
	for i, x := range [6]uint64{r.Count, r.Sum, r.Xor, r.Min, r.Max, r.Check} {
		binary.LittleEndian.PutUint64(result[8*i:], x)
	}
	return result
}

func runScan(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	var result reduction
	completedUnits := 0
	emit := func(units int) {
		if report != nil {
			// result.Count is the cumulative number of samples processed,
			// including the finished part of the unit in flight.
			report(Progress{Units: units, Operations: result.Count, Work: result.Count})
		}
	}
	for unit := 0; unit < spec.Units; unit++ {
		for offset := 0; offset < spec.Effort; offset++ {
			if offset%scanCheckpointSamples == 0 {
				if err := ctx.Err(); err != nil {
					emit(completedUnits)
					return err
				}
				if offset > 0 {
					emit(completedUnits)
				}
			}
			result.add(sampleAt(spec.Seed, result.Count))
		}
		completedUnits++
		emit(completedUnits)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	data := result.bytes()
	return writeAll(output, data[:])
}
