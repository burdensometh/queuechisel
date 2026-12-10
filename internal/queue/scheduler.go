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
	gen     *Generation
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

// TenantEvent observes a generation lifecycle change (retirement or re-add).
type TenantEvent func(kind string, at time.Time, tenant string, generation uint64)

type Scheduler struct {
	mu       sync.Mutex
	changed  chan struct{}
	revision uint64
	cfg      policy.Config
	names    []string
	gens     map[uint64]*Generation
	genOrder []uint64
	current  map[string]uint64
	genSeq   uint64
	records  map[GKey]*entry
	active   map[uint64]*entry
	terminal list.List
	serial   uint64
	waiting  int
	running  int
	floor    int64
	draining bool
	now      func() time.Time
	record   func(string, time.Time, Job)

	lastRetirements []Retirement
	tenantEvent     TenantEvent
}

func New(cfg policy.Config, now func() time.Time, record func(string, time.Time, Job)) (*Scheduler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	s := &Scheduler{
		now:      now,
		record:   record,
		changed:  make(chan struct{}),
		revision: 1,
		cfg:      cfg.Clone(),
		names:    cfg.Names(),
		gens:     make(map[uint64]*Generation),
		current:  make(map[string]uint64),
		records:  make(map[GKey]*entry),
		active:   make(map[uint64]*entry),
	}
	for _, name := range s.names {
		g := s.newGenerationLocked(name, s.cfg)
		s.gens[g.ID] = g
		s.genOrder = append(s.genOrder, g.ID)
		s.current[name] = g.ID
	}
	return s, nil
}

// SetTenantSink installs a callback for tenant generation lifecycle events.
func (s *Scheduler) SetTenantSink(sink TenantEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tenantEvent = sink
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

// Hello resolves the revision and the active generation a new work connection
// binds to for the named tenant.
func (s *Scheduler) Hello(name string) (revision uint64, generation uint64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return s.revision, 0, false
	}
	gid, exists := s.current[name]
	if !exists {
		return s.revision, 0, false
	}
	return s.revision, gid, true
}

// SessionRevision keeps the legacy session check working for callers that only
// need the revision and availability of a configured tenant.
func (s *Scheduler) SessionRevision(name string) (uint64, bool) {
	revision, _, ok := s.Hello(name)
	return revision, ok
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

	// Tenants absent from the replacement document retire their current
	// generation instead of being deleted: the old generation stays alive to
	// drain its leases and serve the connections bound to it.
	retirements := make([]Retirement, 0)
	for name, gid := range s.current {
		if _, exists := next.Tenants[name]; exists {
			continue
		}
		g := s.gens[gid]
		g.Retired = true
		delete(s.current, name)
		retirement := Retirement{Tenant: name, Generation: gid, Waiting: g.t.waiting, Running: g.t.running}
		retirements = append(retirements, retirement)
		s.emitTenantEvent("tenant_retired", s.now(), retirement)
	}
	sort.Slice(retirements, func(i, j int) bool { return retirements[i].Generation < retirements[j].Generation })

	// Names present in the new document without an active generation get a
	// fresh incarnation. This is what allows the same tenant name to be
	// onboarded immediately after its previous generation was retired.
	for _, name := range next.Names() {
		if _, exists := s.current[name]; exists {
			continue
		}
		g := s.newGenerationLocked(name, next)
		s.gens[g.ID] = g
		s.genOrder = append(s.genOrder, g.ID)
		s.current[name] = g.ID
		s.emitTenantEvent("tenant_generation_added", s.now(), Retirement{Tenant: name, Generation: g.ID})
	}

	s.cfg = next
	s.names = next.Names()
	s.revision++
	s.lastRetirements = retirements
	evicted := s.trim()
	s.notify()
	return policy.Revision{Version: s.revision, Config: next.Clone()}, changes, evicted, nil
}

// Submit is the legacy Key-based entry point: it admits against the currently
// active generation of the key's tenant.
func (s *Scheduler) Submit(key Key, spec work.Spec) (Receipt, error) {
	return s.SubmitScope(Scope{Tenant: key.Tenant}, key.ID, spec)
}

func (s *Scheduler) emit(kind string, at time.Time, job Job) {
	if s.record != nil {
		s.record(kind, at, copyJob(job))
	}
}

func (s *Scheduler) admission(t *tenant, l *lane, tenantQueueLimit, laneQueueLimit int) error {
	if s.waiting >= s.cfg.Queued {
		return &Failure{Code: "node_queue_full", Detail: "node queue limit reached"}
	}
	if t.waiting >= tenantQueueLimit {
		return &Failure{Code: "tenant_queue_full", Detail: "tenant queue limit reached"}
	}
	if l.waiting.Len() >= laneQueueLimit {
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

// Job is the legacy operations lookup: active generation first, then the
// newest retired generation of the tenant.
func (s *Scheduler) Job(key Key) (Job, error) {
	return s.JobAdmin(key, 0)
}

// List pages the currently active generation of the tenant.
func (s *Scheduler) List(tenant string, class policy.Class, state State, after uint64, limit int) Page {
	return s.ListScope(Scope{Tenant: tenant}, class, state, after, limit)
}

// Await waits on the currently active generation of the key's tenant.
func (s *Scheduler) Await(ctx context.Context, key Key) (Job, error) {
	return s.AwaitScope(ctx, Scope{Tenant: key.Tenant}, key.ID)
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
		job.Artifact = &artifact
	}
	return job
}
