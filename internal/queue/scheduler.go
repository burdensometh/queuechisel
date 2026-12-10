package queue

import (
	"container/list"
	"context"
	"sort"
	"sync"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

type entry struct {
	job     Job
	element *list.Element
	stop    context.CancelFunc
}

type lane struct {
	waiting list.List
	running int
	service int64
}

type tenant struct {
	lanes   map[policy.Class]*lane
	waiting int
	running int
	service int64
	floor   int64
}

type Scheduler struct {
	mu       sync.Mutex
	changed  chan struct{}
	revision uint64
	cfg      policy.Config
	names    []string
	tenants  map[string]*tenant
	records  map[Key]*entry
	active   map[uint64]*entry
	terminal list.List
	serial   uint64
	waiting  int
	running  int
	floor    int64
	draining bool
	now      func() time.Time
	record   func(string, time.Time, Job)
	// inputIdentity returns the currently installed render-input generation.
	// It is sampled once when a render job is accepted so the job is pinned to
	// that generation for its whole life, including while queued.
	inputIdentity func() work.InputIdentity
}

// SetInputIdentityProvider binds the render-input generation source. It is
// installed before the node starts accepting work.
func (s *Scheduler) SetInputIdentityProvider(current func() work.InputIdentity) {
	s.mu.Lock()
	s.inputIdentity = current
	s.mu.Unlock()
}

func New(cfg policy.Config, now func() time.Time, record func(string, time.Time, Job)) (*Scheduler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	s := &Scheduler{
		now: now, record: record,
		changed:  make(chan struct{}),
		revision: 1,
		cfg:      cfg.Clone(),
		names:    cfg.Names(),
		tenants:  make(map[string]*tenant),
		records:  make(map[Key]*entry),
		active:   make(map[uint64]*entry),
	}
	for _, name := range s.names {
		s.tenants[name] = newTenant(s.floor)
	}
	return s, nil
}

func newTenant(floor int64) *tenant {
	t := &tenant{lanes: make(map[policy.Class]*lane), service: floor}
	for _, class := range policy.Classes() {
		t.lanes[class] = &lane{}
	}
	return t
}

func (s *Scheduler) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Scheduler) SessionRevision(name string) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.revision, s.tenants[name] != nil && !s.draining
}

func (s *Scheduler) Version() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.revision
}

func (s *Scheduler) Revision() policy.Revision {
	s.mu.Lock()
	defer s.mu.Unlock()
	return policy.Revision{Version: s.revision, Config: s.cfg.Clone()}
}

func (s *Scheduler) Update(update policy.Update) (policy.Revision, []policy.Change, []Job, error) {
	if err := update.Config.Validate(); err != nil {
		return policy.Revision{}, nil, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUpdate(update); err != nil {
		return policy.Revision{}, nil, nil, err
	}
	changes := policy.Differences(s.cfg, update.Config)
	next := update.Config.Clone()
	for name := range s.tenants {
		if _, exists := next.Tenants[name]; !exists {
			delete(s.tenants, name)
		}
	}
	for name := range next.Tenants {
		if s.tenants[name] == nil {
			s.tenants[name] = newTenant(s.floor)
		}
	}
	s.cfg = next
	s.names = next.Names()
	s.revision++
	evicted := s.trim()
	s.notify()
	return policy.Revision{Version: s.revision, Config: next.Clone()}, changes, evicted, nil
}

func (s *Scheduler) Submit(key Key, spec work.Spec) (Receipt, error) {
	if !policy.ValidTenant(key.Tenant) || !policy.ValidJob(key.ID) {
		return Receipt{}, &Failure{Code: "invalid_job", Detail: "invalid tenant or job identifier"}
	}
	if err := spec.Validate(); err != nil {
		return Receipt{}, &Failure{Code: "invalid_work", Detail: err.Error()}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous := s.records[key]; previous != nil {
		if previous.job.Spec != spec {
			return Receipt{}, &Failure{Code: "job_conflict", Detail: "job identifier has different work"}
		}
		return Receipt{Job: copyJob(previous.job), Duplicate: true}, nil
	}
	t := s.tenants[key.Tenant]
	if t == nil {
		return Receipt{}, &Failure{Code: "unknown_tenant", Detail: "tenant is not configured"}
	}
	if s.draining {
		return Receipt{}, &Failure{Code: "draining", Detail: "the node is closing"}
	}
	l := t.lanes[spec.Class]
	if err := s.admission(t, l, key.Tenant, spec.Class); err != nil {
		return Receipt{}, err
	}
	s.serial++
	job := Job{
		Key: key, Spec: spec, Serial: s.serial, State: Queued,
		Accepted: s.now(), AcceptedRevision: s.revision,
	}
	if spec.Class == policy.Render && s.inputIdentity != nil {
		job.PinInput(s.inputIdentity())
	}
	item := &entry{job: job}
	s.enqueue(t, l, item)
	s.records[key] = item
	s.emit("accepted", item.job.Accepted, item.job)
	s.notify()
	return Receipt{Job: copyJob(item.job)}, nil
}

func (s *Scheduler) emit(kind string, at time.Time, job Job) {
	if s.record != nil {
		s.record(kind, at, copyJob(job))
	}
}

func (s *Scheduler) admission(t *tenant, l *lane, name string, class policy.Class) error {
	if s.waiting >= s.cfg.Queued {
		return &Failure{Code: "node_queue_full", Detail: "node queue limit reached"}
	}
	if t.waiting >= s.cfg.Tenants[name].Queued {
		return &Failure{Code: "tenant_queue_full", Detail: "tenant queue limit reached"}
	}
	if l.waiting.Len() >= s.cfg.Lane(name, class).Queued {
		return &Failure{Code: "lane_queue_full", Detail: "work class queue limit reached"}
	}
	return nil
}

func (s *Scheduler) enqueue(t *tenant, l *lane, item *entry) {
	if t.waiting == 0 {
		t.service = max(t.service, s.floor)
	}
	if l.waiting.Len() == 0 {
		l.service = max(l.service, t.floor)
	}
	item.element = l.waiting.PushBack(item)
	t.waiting++
	s.waiting++
}

func (s *Scheduler) remove(t *tenant, l *lane, item *entry) {
	l.waiting.Remove(item.element)
	item.element = nil
	t.waiting--
	s.waiting--
}

func (s *Scheduler) Job(key Key) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.records[key]; item != nil {
		return copyJob(item.job), nil
	}
	return Job{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
}

func (s *Scheduler) List(tenant string, class policy.Class, state State, after uint64, limit int) Page {
	s.mu.Lock()
	defer s.mu.Unlock()
	matching := make([]Job, 0)
	for key, item := range s.records {
		if key.Tenant != tenant || item.job.Serial <= after {
			continue
		}
		if class != "" && class != item.job.Spec.Class {
			continue
		}
		if state != "" && state != item.job.State {
			continue
		}
		matching = append(matching, item.job)
	}
	sort.Slice(matching, func(i, j int) bool { return matching[i].Serial < matching[j].Serial })
	limit = min(max(1, limit), 128)
	length := min(limit, len(matching))
	result := Page{Jobs: make([]Job, 0, length), Next: after, More: len(matching) > length, Revision: s.revision}
	for _, job := range matching[:length] {
		result.Jobs = append(result.Jobs, copyJob(job))
		result.Next = job.Serial
	}
	return result
}

func (s *Scheduler) Await(ctx context.Context, key Key) (Job, error) {
	s.mu.Lock()
	item := s.records[key]
	if item == nil {
		s.mu.Unlock()
		return Job{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
	}
	for {
		if item.job.State.Terminal() {
			job := copyJob(item.job)
			s.mu.Unlock()
			return job, nil
		}
		next := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return Job{}, ctx.Err()
		case <-next:
		}
		s.mu.Lock()
	}
}

func copyJob(job Job) Job {
	if job.Started != nil {
		t := *job.Started
		job.Started = &t
	}
	if job.Ended != nil {
		t := *job.Ended
		job.Ended = &t
	}
	if job.Artifact != nil {
		artifact := *job.Artifact
		if job.Artifact.Input != nil {
			input := *job.Artifact.Input
			artifact.Input = &input
		}
		job.Artifact = &artifact
	}
	if job.Input != nil {
		input := *job.Input
		job.Input = &input
	}
	if job.RenderInput != nil {
		input := *job.RenderInput
		job.RenderInput = &input
	}
	return job
}
