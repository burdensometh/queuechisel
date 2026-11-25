package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

const maxClients = 24
const maxPlansPerClient = 12

type loadPlan struct {
	Prefix     string       `json:"prefix"`
	DurationMS int          `json:"duration_ms"`
	DrainMS    int          `json:"drain_ms"`
	Clients    []clientPlan `json:"clients"`
}

type clientPlan struct {
	Name       string      `json:"name"`
	Tenant     string      `json:"tenant"`
	IntervalMS int         `json:"interval_ms"`
	Inflight   int         `json:"inflight"`
	Work       []work.Spec `json:"work"`
}

type workloadReport struct {
	Prefix   string         `json:"prefix"`
	Instance string         `json:"instance"`
	PID      int            `json:"pid"`
	Start    time.Time      `json:"start"`
	End      time.Time      `json:"end"`
	Clients  []clientReport `json:"clients"`
}

type clientReport struct {
	Name        string            `json:"name"`
	Tenant      string            `json:"tenant"`
	Session     uint64            `json:"session"`
	Accepted    uint64            `json:"accepted"`
	Succeeded   uint64            `json:"succeeded"`
	Failed      uint64            `json:"failed"`
	Canceled    uint64            `json:"canceled"`
	Rejected    map[string]uint64 `json:"rejected"`
	Outstanding []pendingJob      `json:"outstanding"`
	Classes     []classReport     `json:"classes"`
	Failure     string            `json:"failure,omitempty"`
}

type classReport struct {
	Class        policy.Class `json:"class"`
	Accepted     uint64       `json:"accepted"`
	Succeeded    uint64       `json:"succeeded"`
	Units        uint64       `json:"units"`
	LastRevision uint64       `json:"last_revision"`
}

type pendingJob struct {
	ID     string       `json:"id"`
	Serial uint64       `json:"serial"`
	Class  policy.Class `json:"class"`
}

func loadNode(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("load", errOut)
	host := f.String("tcp", "127.0.0.1:7417", "node work listener")
	path := f.String("plan", "", "bounded JSON workload description")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *path == "" {
		return errors.New("load needs -plan PATH")
	}
	plan, err := readLoad(*path)
	if err != nil {
		return err
	}
	report, loadErr := executeLoad(ctx, *host, plan)
	if report.Instance != "" {
		return errors.Join(loadErr, pretty(out, report))
	}
	return loadErr
}

func readLoad(path string) (loadPlan, error) {
	f, err := os.Open(path)
	if err != nil {
		return loadPlan{}, err
	}
	defer f.Close()
	var plan loadPlan
	if err := policy.Decode(f, &plan); err != nil {
		return loadPlan{}, err
	}
	return plan, plan.validate()
}

func (p loadPlan) validate() error {
	if !policy.ValidJob(p.Prefix) || len(p.Prefix) > 24 {
		return errors.New("prefix must be a job identifier up to 24 characters")
	}
	if p.DurationMS < 100 || p.DurationMS > 120000 || p.DrainMS < 1 || p.DrainMS > 30000 {
		return errors.New("duration_ms must be 100–120000 and drain_ms must be 1–30000")
	}
	if len(p.Clients) == 0 || len(p.Clients) > maxClients {
		return fmt.Errorf("plan must contain between 1 and %d clients", maxClients)
	}
	names := make(map[string]bool)
	for _, c := range p.Clients {
		if err := c.validate(); err != nil {
			return fmt.Errorf("client %q: %w", c.Name, err)
		}
		if names[c.Name] {
			return fmt.Errorf("client name %q is repeated", c.Name)
		}
		names[c.Name] = true
	}
	return nil
}

func (p clientPlan) validate() error {
	if !policy.ValidJob(p.Name) || len(p.Name) > 16 || !policy.ValidTenant(p.Tenant) {
		return errors.New("valid client name (up to 16 characters) and tenant required")
	}
	if p.IntervalMS < 5 || p.IntervalMS > 2000 || p.Inflight < 1 || p.Inflight > 64 {
		return errors.New("interval_ms must be 5–2000 and inflight must be 1–64")
	}
	if len(p.Work) == 0 || len(p.Work) > maxPlansPerClient {
		return fmt.Errorf("one to %d work descriptors required", maxPlansPerClient)
	}
	for i, spec := range p.Work {
		if err := spec.Validate(); err != nil {
			return fmt.Errorf("work %d: %w", i+1, err)
		}
	}
	return nil
}

func executeLoad(ctx context.Context, addr string, plan loadPlan) (workloadReport, error) {
	clients := make([]*wire.Client, 0, len(plan.Clients))
	defer func() {
		for _, c := range clients {
			c.Close()
		}
	}()
	var instance string
	var pid int
	for _, p := range plan.Clients {
		c, err := wire.OpenClient(ctx, addr, p.Tenant, 2*time.Second)
		if err != nil {
			return workloadReport{}, fmt.Errorf("open client %s: %w", p.Name, err)
		}
		clients = append(clients, c)
		hello := c.Hello()
		if instance == "" {
			instance, pid = hello.Instance, hello.PID
		}
		if hello.Instance != instance || hello.PID != pid {
			return workloadReport{}, errors.New("load clients connected to different node instances")
		}
	}
	start := time.Now()
	due := start.Add(time.Duration(plan.DurationMS) * time.Millisecond)
	drain := due.Add(time.Duration(plan.DrainMS) * time.Millisecond)
	run, cancel := context.WithDeadline(ctx, drain)
	defer cancel()
	done := make(chan clientReport, len(clients))
	for i, c := range clients {
		machine := newLoadClient(c, plan.Prefix, plan.Clients[i])
		go func() { done <- machine.run(run, due) }()
	}
	report := workloadReport{Prefix: plan.Prefix, Instance: instance, PID: pid, Start: start}
	var problems []error
	for range clients {
		result := <-done
		if result.Failure != "" {
			problems = append(problems, fmt.Errorf("%s: %s", result.Name, result.Failure))
		}
		if len(result.Outstanding) != 0 {
			problems = append(problems, fmt.Errorf("%s: %d jobs remained outstanding", result.Name, len(result.Outstanding)))
		}
		if result.Failed != 0 || result.Canceled != 0 {
			problems = append(problems, fmt.Errorf("%s: %d failed and %d canceled", result.Name, result.Failed, result.Canceled))
		}
		report.Clients = append(report.Clients, result)
	}
	report.End = time.Now()
	slices.SortFunc(report.Clients, func(a, b clientReport) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return report, errors.Join(problems...)
}

type loadClient struct {
	wire    *wire.Client
	plan    clientPlan
	prefix  string
	seq     uint64
	next    time.Time
	pending []pendingJob
	report  clientReport
	stats   map[policy.Class]*classReport
}

func newLoadClient(c *wire.Client, prefix string, p clientPlan) *loadClient {
	machine := &loadClient{
		wire: c, plan: p, prefix: prefix,
		pending: make([]pendingJob, 0, p.Inflight),
		report:  clientReport{Name: p.Name, Tenant: p.Tenant, Session: c.Hello().Session, Rejected: make(map[string]uint64)},
		stats:   make(map[policy.Class]*classReport),
	}
	for _, class := range policy.Classes() {
		machine.stats[class] = &classReport{Class: class}
	}
	return machine
}

func (m *loadClient) run(ctx context.Context, due time.Time) clientReport {
	if err := m.loop(ctx, due); err != nil {
		m.report.Failure = err.Error()
	}
	m.report.Outstanding = m.pending
	for _, class := range policy.Classes() {
		stats := m.stats[class]
		if stats.Accepted != 0 {
			m.report.Classes = append(m.report.Classes, *stats)
		}
	}
	return m.report
}

func (m *loadClient) loop(ctx context.Context, due time.Time) error {
	interval := time.Duration(m.plan.IntervalMS) * time.Millisecond
	for ctx.Err() == nil {
		now := time.Now()
		offering := now.Before(due)
		if !offering && len(m.pending) == 0 {
			return nil
		}
		eligible := offering && len(m.pending) < m.plan.Inflight
		if eligible && !now.Before(m.next) {
			if err := m.offer(ctx); err != nil {
				return err
			}
			m.next = now.Add(interval)
			continue
		}
		if len(m.pending) != 0 {
			if err := m.poll(ctx); err != nil {
				return err
			}
			if err := waitDelay(ctx, 5*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		until := min(time.Until(m.next), time.Until(due))
		if err := waitDelay(ctx, until); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func waitDelay(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (m *loadClient) offer(ctx context.Context) error {
	spec := m.plan.Work[m.seq%uint64(len(m.plan.Work))]
	m.seq++
	id := m.prefix + "." + m.plan.Name + "." + strconv.FormatUint(m.seq, 10)
	receipt, err := m.wire.Submit(ctx, id, spec)
	if err != nil {
		var remote *wire.RemoteError
		if errors.As(err, &remote) {
			switch remote.Fault.Code {
			case "node_queue_full", "tenant_queue_full", "lane_queue_full":
				m.report.Rejected[remote.Fault.Code]++
				return nil
			}
		}
		return err
	}
	if receipt.Duplicate {
		return fmt.Errorf("load prefix already used for job %s", id)
	}
	m.report.Accepted++
	m.stats[spec.Class].Accepted++
	m.pending = append(m.pending, pendingJob{ID: id, Serial: receipt.Job.Serial, Class: spec.Class})
	return nil
}

func (m *loadClient) poll(ctx context.Context) error {
	ticket := m.pending[0]
	job, err := m.wire.Lookup(ctx, ticket.ID)
	if err != nil {
		return err
	}
	if job.Serial != ticket.Serial || job.Spec.Class != ticket.Class {
		return errors.New("load job identity changed")
	}
	copy(m.pending, m.pending[1:])
	if !job.State.Terminal() {
		m.pending[len(m.pending)-1] = ticket
		return nil
	}
	m.pending = m.pending[:len(m.pending)-1]
	stats := m.stats[job.Spec.Class]
	stats.Units += uint64(job.Progress.Units)
	stats.LastRevision = max(stats.LastRevision, job.LeaseRevision)
	switch job.State {
	case queue.Succeeded:
		m.report.Succeeded++
		stats.Succeeded++
	case queue.Canceled:
		m.report.Canceled++
	case queue.Failed:
		m.report.Failed++
	}
	return nil
}
