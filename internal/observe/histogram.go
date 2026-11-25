package observe

import (
	"time"
)

var delayCeilings = [...]int64{1, 2, 4, 8, 16, 32, 64, 125, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000}

type Delay struct {
	Count     uint64                         `json:"count"`
	SumMicros uint64                         `json:"sum_us"`
	MaxMicros uint64                         `json:"max_us"`
	Buckets   [len(delayCeilings) + 1]uint64 `json:"buckets"`
}

type Quantiles struct {
	P50Micros uint64 `json:"p50_upper_us"`
	P95Micros uint64 `json:"p95_upper_us"`
	P99Micros uint64 `json:"p99_upper_us"`
}

func (d *Delay) Add(value time.Duration) {
	micros := uint64(max(0, value.Microseconds()))
	d.Count++
	d.SumMicros += micros
	d.MaxMicros = max(d.MaxMicros, micros)
	bucket := len(delayCeilings)
	for i, ceiling := range delayCeilings {
		if micros <= uint64(ceiling)*1000 {
			bucket = i
			break
		}
	}
	d.Buckets[bucket]++
}

func (d *Delay) Merge(other Delay) {
	d.Count += other.Count
	d.SumMicros += other.SumMicros
	d.MaxMicros = max(d.MaxMicros, other.MaxMicros)
	for i, n := range other.Buckets {
		d.Buckets[i] += n
	}
}

func delayBounds() []int64 {
	bounds := make([]int64, 0, len(delayCeilings))
	for _, ms := range delayCeilings {
		bounds = append(bounds, ms*1000)
	}
	return bounds
}

func (d Delay) Quantiles() Quantiles {
	return Quantiles{d.percentile(50), d.percentile(95), d.percentile(99)}
}

func (d Delay) percentile(percent uint64) uint64 {
	if d.Count == 0 {
		return 0
	}
	wanted := (d.Count*percent + 99) / 100
	var prefix uint64
	for i, n := range d.Buckets {
		prefix += n
		if prefix >= wanted {
			if i == len(delayCeilings) {
				return d.MaxMicros
			}
			return min(uint64(delayCeilings[i])*1000, d.MaxMicros)
		}
	}
	return d.MaxMicros
}
