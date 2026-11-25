package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
)

const maxObservationBytes = 20 << 20

type comparison struct {
	Instance    string       `json:"instance"`
	PID         int          `json:"pid"`
	SameSession bool         `json:"same_session"`
	Before      windowReport `json:"before"`
	After       windowReport `json:"after"`
}

type windowReport struct {
	Seconds             float64       `json:"seconds"`
	RevisionFirst       uint64        `json:"revision_first"`
	RevisionLast        uint64        `json:"revision_last"`
	Session             uint64        `json:"session"`
	Pings               measuredPing  `json:"pings"`
	Process             *processDelta `json:"process,omitempty"`
	Node                rate          `json:"node"`
	Jobs                []jobRate     `json:"jobs"`
	AttributionComplete bool          `json:"attribution_complete"`
	QueuedFirst         int           `json:"queued_first"`
	QueuedLast          int           `json:"queued_last"`
	ActiveFirst         int           `json:"active_first"`
	ActiveLast          int           `json:"active_last"`
}

type rate struct {
	Accepted            uint64  `json:"accepted"`
	Started             uint64  `json:"started"`
	Succeeded           uint64  `json:"succeeded"`
	Failed              uint64  `json:"failed"`
	Canceled            uint64  `json:"canceled"`
	Units               uint64  `json:"units"`
	SuccessfulPerSecond float64 `json:"successful_per_second"`
	UnitsPerSecond      float64 `json:"units_per_second"`
}

type jobRate struct {
	Tenant string       `json:"tenant"`
	Class  policy.Class `json:"class"`
	Rate   rate         `json:"rate"`
}

type processDelta struct {
	CPUTicks       uint64  `json:"cpu_ticks"`
	TicksPerSecond float64 `json:"ticks_per_second"`
	ReadSyscalls   uint64  `json:"read_syscalls"`
	WriteSyscalls  uint64  `json:"write_syscalls"`
	RSSFirst       uint64  `json:"rss_first"`
	RSSLast        uint64  `json:"rss_last"`
}

type jobSeries struct {
	tenant string
	class  policy.Class
}

func compareSpans(args []string, out, errOut io.Writer) error {
	f := flags("compare", errOut)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 2 {
		return errors.New("usage: queuechisel compare BEFORE.json AFTER.json")
	}
	before, err := readSpan(f.Arg(0))
	if err != nil {
		return err
	}
	after, err := readSpan(f.Arg(1))
	if err != nil {
		return err
	}
	if before.Node.Instance != after.Node.Instance || before.Node.PID != after.Node.PID {
		return errors.New("observation windows must refer to the same node")
	}
	if after.First.At.Before(before.Last.At) {
		return errors.New("observation windows overlap or are out of order")
	}
	a, err := before.report()
	if err != nil {
		return fmt.Errorf("before window: %w", err)
	}
	b, err := after.report()
	if err != nil {
		return fmt.Errorf("after window: %w", err)
	}
	return pretty(out, comparison{
		Instance: before.Node.Instance, PID: before.Node.PID,
		SameSession: before.Node.Session == after.Node.Session, Before: a, After: b,
	})
}

func readSpan(path string) (span, error) {
	f, err := os.Open(path)
	if err != nil {
		return span{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxObservationBytes+1))
	if err != nil {
		return span{}, err
	}
	if len(data) > maxObservationBytes {
		return span{}, errors.New("observation document exceeds size limit")
	}
	var tree span
	if err := json.Unmarshal(data, &tree); err != nil {
		return span{}, fmt.Errorf("decode %s: %w", path, err)
	}
	return tree, tree.validate()
}

func (s span) report() (windowReport, error) {
	a, b := s.First.Metrics, s.Last.Metrics
	seconds := s.Last.At.Sub(s.First.At).Seconds()
	node, err := changeRate(a.Ledger.NodeTotal, b.Ledger.NodeTotal, seconds)
	if err != nil {
		return windowReport{}, err
	}
	window := windowReport{
		Seconds: seconds, RevisionFirst: a.Queue.Revision, RevisionLast: b.Queue.Revision,
		Session: s.Node.Session, Pings: pingStats(s.Pings), Node: node,
		QueuedFirst: a.Queue.Queued, QueuedLast: b.Queue.Queued, ActiveFirst: a.Queue.Running, ActiveLast: b.Queue.Running,
		Process:             sampleChange(s.First.Process, s.Last.Process),
		AttributionComplete: a.Ledger.Overflow.CollapsedSeries == b.Ledger.Overflow.CollapsedSeries,
	}
	if window.AttributionComplete {
		window.Jobs, err = jobRates(a.Ledger.Jobs, b.Ledger.Jobs, seconds)
		if err != nil {
			return windowReport{}, err
		}
	}
	return window, nil
}

func sampleChange(a, b observe.Process) *processDelta {
	x, y := a.Kernel, b.Kernel
	if x == nil || y == nil || x.StartTicks != y.StartTicks || !b.At.After(a.At) {
		return nil
	}
	if x.UserTicks > y.UserTicks || x.SystemTicks > y.SystemTicks || x.ReadSyscalls > y.ReadSyscalls || x.WriteSyscalls > y.WriteSyscalls {
		return nil
	}
	ticks := (y.UserTicks - x.UserTicks) + (y.SystemTicks - x.SystemTicks)
	return &processDelta{
		CPUTicks: ticks, TicksPerSecond: float64(ticks) / b.At.Sub(a.At).Seconds(),
		ReadSyscalls: y.ReadSyscalls - x.ReadSyscalls, WriteSyscalls: y.WriteSyscalls - x.WriteSyscalls,
		RSSFirst: x.RSSBytes, RSSLast: y.RSSBytes,
	}
}

func jobRates(a, b []observe.Row, seconds float64) ([]jobRate, error) {
	previous := make(map[jobSeries]observe.Counts, len(a))
	for _, row := range a {
		previous[jobSeries{row.Tenant, row.Class}] = row.Total
	}
	out := make([]jobRate, 0, len(b))
	for _, row := range b {
		key := jobSeries{row.Tenant, row.Class}
		rate, err := changeRate(previous[key], row.Total, seconds)
		if err != nil {
			return nil, fmt.Errorf("series %s/%s: %w", row.Tenant, row.Class, err)
		}
		delete(previous, key)
		out = append(out, jobRate{Tenant: row.Tenant, Class: row.Class, Rate: rate})
	}
	if len(previous) != 0 {
		return nil, errors.New("series disappeared during the observation window")
	}
	slices.SortFunc(out, func(a, b jobRate) int {
		if d := strings.Compare(a.Tenant, b.Tenant); d != 0 {
			return d
		}
		return strings.Compare(string(a.Class), string(b.Class))
	})
	return out, nil
}

func changeRate(a, b observe.Counts, seconds float64) (rate, error) {
	if a.Accepted > b.Accepted || a.Started > b.Started || a.Succeeded > b.Succeeded || a.Failed > b.Failed || a.Canceled > b.Canceled || a.Units > b.Units {
		return rate{}, errors.New("work counter moved backwards")
	}
	success := b.Succeeded - a.Succeeded
	units := b.Units - a.Units
	return rate{
		Accepted: b.Accepted - a.Accepted, Started: b.Started - a.Started, Succeeded: success,
		Failed: b.Failed - a.Failed, Canceled: b.Canceled - a.Canceled, Units: units,
		SuccessfulPerSecond: float64(success) / seconds, UnitsPerSecond: float64(units) / seconds,
	}, nil
}
