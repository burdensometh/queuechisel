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
}

func (p Progress) ValidFor(s Spec) bool {
	if p.Units < 0 || p.Units > s.Units {
		return false
	}
	n := uint64(p.Units) * uint64(s.Effort)
	if s.Class == policy.Render {
		return p.Operations == p.Units64() && p.ReadBytes == n && p.WroteBytes == n
	}
	return p.Operations == n && p.ReadBytes == 0 && p.WroteBytes == 0
}

func (p Progress) Units64() uint64 {
	return uint64(p.Units)
}
