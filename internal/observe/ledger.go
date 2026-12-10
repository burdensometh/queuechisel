package observe

import (
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"slices"
	"sync"
	"time"
)

const WindowSeconds = 60
const maxSeries = policy.MaxTenants * 3
const MinEvents = 16
const MaxEvents = 16384

type identity struct {
	Tenant string
	Class  policy.Class
}

type Counts struct {
	Accepted   uint64 `json:"accepted"`
	Started    uint64 `json:"started"`
	Succeeded  uint64 `json:"succeeded"`
	Failed     uint64 `json:"failed"`
	Canceled   uint64 `json:"canceled"`
	Units      uint64 `json:"units"`
	Operations uint64 `json:"operations"`
	ReadBytes  uint64 `json:"read_bytes"`
	WroteBytes uint64 `json:"wrote_bytes"`
	QueueWait  Delay  `json:"queue_wait"`
	RunTime    Delay  `json:"run_time"`
	Turnaround Delay  `json:"turnaround"`
}

type Row struct {
	Tenant     string       `json:"tenant"`
	Class      policy.Class `json:"class"`
	Total      Counts       `json:"total"`
	Recent     Counts       `json:"recent"`
	QueueWait  Quantiles    `json:"recent_queue_wait"`
	RunTime    Quantiles    `json:"recent_run_time"`
	Turnaround Quantiles    `json:"recent_turnaround"`
}

type Slot struct {
	epoch  int64
	counts Counts
}

type series struct {
	touched int64
	totals  Counts
	slots   [WindowSeconds]Slot
}

type Ledger struct {
	mu          sync.Mutex
	origin      time.Time
	series      map[identity]*series
	overflow    *series
	totals      series
	events      ring
	connections connectionBook
}

type Snapshot struct {
	AgeMS           int64         `json:"age_ms"`
	WindowSeconds   int           `json:"window_seconds"`
	DelayCeilingsUS []int64       `json:"delay_ceilings_us"`
	Jobs            []Row         `json:"jobs"`
	NodeTotal       Counts        `json:"node_total"`
	NodeRecent      Counts        `json:"node_recent"`
	Overflow        CountOverflow `json:"overflow"`
	Connections     Connections   `json:"connections"`
	LastEvent       uint64        `json:"last_event"`
}

type CountOverflow struct {
	Total           Counts `json:"total"`
	Recent          Counts `json:"recent"`
	CollapsedSeries uint64 `json:"collapsed_series"`
}

func New(now time.Time, eventLimit int) *Ledger {
	return &Ledger{
		origin: now, series: make(map[identity]*series),
		overflow: &series{}, events: newRing(eventLimit),
		connections: connectionBook{active: make(map[uint64]Session)},
	}
}

func (l *Ledger) Job(kind string, at time.Time, job queue.Job) {
	l.mu.Lock()
	defer l.mu.Unlock()
	tick := l.tick(at)
	key := identity{job.Tenant, job.Spec.Class}
	current := l.series[key]
	if current == nil {
		if len(l.series) == maxSeries {
			l.collapseOldest()
		}
		current = &series{}
		l.series[key] = current
	}
	current.touched = tick
	current.totalAndSlot(tick, kind, at, job)
	l.totals.totalAndSlot(tick, kind, at, job)
	l.events.append(Event{
		Kind: kind, Time: at, Tenant: job.Tenant, Class: job.Spec.Class,
		Serial: job.Serial, JobID: job.ID, LeaseRevision: job.LeaseRevision, State: job.State,
		Units: job.Progress.Units,
	})
}

func (s *series) totalAndSlot(tick int64, kind string, at time.Time, job queue.Job) {
	s.totals.apply(kind, at, job)
	slot := &s.slots[tick%WindowSeconds]
	if slot.epoch != tick {
		*slot = Slot{epoch: tick}
	}
	slot.counts.apply(kind, at, job)
}

func (l *Ledger) tick(at time.Time) int64 {
	return max(0, int64(at.Sub(l.origin)/time.Second))
}

func (l *Ledger) collapseOldest() {
	var oldest identity
	var state *series
	for key, candidate := range l.series {
		if state == nil || candidate.touched < state.touched || (candidate.touched == state.touched && compareKeys(key, oldest) < 0) {
			oldest, state = key, candidate
		}
	}
	l.overflow.totals.Merge(state.totals)
	l.overflow.touched++
	for i, original := range state.slots {
		at := &l.overflow.slots[i]
		if original.epoch > at.epoch {
			*at = original
		} else if original.epoch == at.epoch {
			at.counts.Merge(original.counts)
		}
	}
	delete(l.series, oldest)
}

func compareKeys(a, b identity) int {
	if a.Tenant < b.Tenant || a.Tenant == b.Tenant && a.Class < b.Class {
		return -1
	}
	if a == b {
		return 0
	}
	return 1
}

func (l *Ledger) Snapshot(at time.Time, seconds int, activeList bool) Snapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	seconds = min(max(seconds, 1), WindowSeconds)
	tick := l.tick(at)
	keys := make([]identity, 0, len(l.series))
	for key := range l.series {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, compareKeys)
	result := Snapshot{
		AgeMS: max(0, at.Sub(l.origin).Milliseconds()), WindowSeconds: seconds,
		DelayCeilingsUS: delayBounds(), Jobs: make([]Row, 0, len(keys)), LastEvent: l.events.next,
		Connections: l.connections.snapshot(activeList),
		NodeTotal:   l.totals.totals, NodeRecent: l.totals.recent(tick, seconds),
		Overflow: CountOverflow{
			Total: l.overflow.totals, Recent: l.overflow.recent(tick, seconds),
			CollapsedSeries: uint64(l.overflow.touched),
		},
	}
	for _, key := range keys {
		s := l.series[key]
		fresh := s.recent(tick, seconds)
		result.Jobs = append(result.Jobs, Row{
			Tenant: key.Tenant, Class: key.Class, Total: s.totals, Recent: fresh,
			QueueWait: fresh.QueueWait.Quantiles(), RunTime: fresh.RunTime.Quantiles(),
			Turnaround: fresh.Turnaround.Quantiles(),
		})
	}
	return result
}

func (s *series) recent(current int64, seconds int) Counts {
	var total Counts
	earliest := current - int64(seconds) + 1
	for _, slot := range s.slots {
		if slot.epoch >= earliest && slot.epoch <= current {
			total.Merge(slot.counts)
		}
	}
	return total
}

func (c *Counts) Merge(o Counts) {
	c.Accepted += o.Accepted
	c.Started += o.Started
	c.Succeeded += o.Succeeded
	c.Failed += o.Failed
	c.Canceled += o.Canceled
	c.Units += o.Units
	c.Operations += o.Operations
	c.ReadBytes += o.ReadBytes
	c.WroteBytes += o.WroteBytes
	c.QueueWait.Merge(o.QueueWait)
	c.RunTime.Merge(o.RunTime)
	c.Turnaround.Merge(o.Turnaround)
}

func (c *Counts) apply(kind string, at time.Time, job queue.Job) {
	switch kind {
	case "accepted":
		c.Accepted++
	case "started":
		c.Started++
		c.QueueWait.Add(at.Sub(job.Accepted))
	case "retry":
		// A re-queued attempt is not terminal: only account the time it ran.
		if job.Started != nil {
			c.RunTime.Add(at.Sub(*job.Started))
		}
	case "finished":
		switch job.State {
		case queue.Succeeded:
			c.Succeeded++
		case queue.Failed:
			c.Failed++
		case queue.Canceled:
			c.Canceled++
		}
		if job.Started != nil {
			c.RunTime.Add(at.Sub(*job.Started))
		}
		c.Turnaround.Add(at.Sub(job.Accepted))
		c.Units += uint64(job.Progress.Units)
		c.Operations += job.Progress.Operations
		c.ReadBytes += job.Progress.ReadBytes
		c.WroteBytes += job.Progress.WroteBytes
	}
}
