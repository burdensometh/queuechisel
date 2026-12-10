package work

import (
	"errors"
	"fmt"
	"queuechisel/internal/policy"
)

const (
	MaxUnits       = 16384
	MaxUnitRounds  = 32768
	MaxFileBlock   = 64 << 10
	MinFileBlock   = 256
	MaxResultBytes = 32 << 20
)

type Spec struct {
	Class  policy.Class `json:"class"`
	Units  int          `json:"units"`
	Effort int          `json:"effort"`
	Seed   uint64       `json:"seed"`
}

func (s Spec) Validate() error {
	if !s.Class.Valid() {
		return errors.New("unknown work class")
	}
	if s.Units < 1 || s.Units > MaxUnits {
		return fmt.Errorf("units must be between 1 and %d", MaxUnits)
	}
	switch s.Class {
	case policy.Render:
		if s.Effort < MinFileBlock || s.Effort > MaxFileBlock || s.Effort%64 != 0 {
			return fmt.Errorf("render block size must be a multiple of 64 between %d and %d", MinFileBlock, MaxFileBlock)
		}
		if s.Effort*s.Units > MaxResultBytes {
			return fmt.Errorf("render output must fit in %d bytes", MaxResultBytes)
		}
	default:
		if s.Effort < 1 || s.Effort > MaxUnitRounds {
			return fmt.Errorf("rounds must be between 1 and %d", MaxUnitRounds)
		}
	}
	return nil
}

func (s Spec) Cost() int64 {
	switch s.Class {
	case policy.Interactive:
		return int64(s.Units) * int64(1+(s.Effort-1)/64)
	case policy.Scan:
		return int64(s.Units) * int64(1+(s.Effort-1)/256)
	case policy.Render:
		return int64(s.Units) * int64(1+(s.Effort-1)/4096)
	}
	return 0
}

func (s Spec) PayloadLimit() int64 {
	if s.Class == policy.Render {
		return int64(s.Units * s.Effort)
	}
	if s.Class == policy.Scan {
		return 48
	}
	return 40
}

type Progress struct {
	Units      int    `json:"units"`
	Operations uint64 `json:"operations"`
	ReadBytes  uint64 `json:"read_bytes"`
	WroteBytes uint64 `json:"wrote_bytes"`
	// Work is the cumulative fine-grained amount of completed billable work
	// in the class's native unit: SHA rounds for interactive, reduction
	// samples for scan, and transformed render bytes. It carries the part of
	// a unit finished between whole-unit reports so cancellation can settle
	// exactly the work actually done. Reports that only advance whole units
	// may leave it zero; CompletedWork falls back to the class counters.
	Work uint64 `json:"work,omitempty"`
}

// WorkTotal is the fine-grained work amount the full specification performs:
// Effort rounds/samples per unit for the CPU classes, Effort bytes per render
// block.
func (s Spec) WorkTotal() uint64 {
	return uint64(s.Units) * uint64(s.Effort)
}

// CompletedWork returns the measured amount of work actually performed,
// clamped to the specification's total.
func (p Progress) CompletedWork(s Spec) uint64 {
	total := s.WorkTotal()
	done := p.Work
	if done == 0 {
		switch s.Class {
		case policy.Render:
			// Whole-unit reports carry equal read/write byte totals; a block
			// read ahead can be visible in ReadBytes before its write.
			done = p.WroteBytes
			if p.ReadBytes > done {
				done = p.ReadBytes
			}
		default:
			done = p.Operations
		}
	}
	return min(done, total)
}

func (p Progress) ValidFor(s Spec) bool {
	if p.Units < 0 || p.Units > s.Units {
		return false
	}
	units := uint64(p.Units)
	effort := uint64(s.Effort)
	total := uint64(s.Units) * effort
	switch s.Class {
	case policy.Render:
		// Operations counts fully finished blocks. Writes complete only after
		// a whole block, so WroteBytes tracks Units exactly; the block in
		// flight may already have been read (and partially transformed).
		if p.Operations != units {
			return false
		}
		written := units * effort
		if p.WroteBytes != written || p.ReadBytes < written || p.ReadBytes > written+effort || p.ReadBytes > total {
			return false
		}
		if p.Work != 0 && (p.Work < p.WroteBytes || p.Work > p.ReadBytes || p.Work > total) {
			return false
		}
		return true
	default:
		// For the CPU classes Operations is the cumulative number of rounds or
		// samples executed. With u whole units reported it lies between
		// u*Effort and (u+1)*Effort, allowing the finished part of the unit
		// currently in flight to be billed. The final snapshot is exact.
		base := units * effort
		if p.Operations < base || p.Operations > min(total, base+effort) {
			return false
		}
		if p.Units == s.Units && p.Operations != total {
			return false
		}
		if p.ReadBytes != 0 || p.WroteBytes != 0 {
			return false
		}
		if p.Work != 0 && (p.Work < base || p.Work > p.Operations || p.Work > total) {
			return false
		}
		return true
	}
}

func (p Progress) Units64() uint64 {
	return uint64(p.Units)
}
