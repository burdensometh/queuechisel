package queue

import (
	"context"
	"sort"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

// Generation is one incarnation of a tenant name. The generation that the
// installed policy names is active and uses the live policy limits. A
// generation detached by a policy replacement is retired: its accepted work
// keeps running under the limits frozen at retirement and its bound sessions
// keep reading and waiting on it, but no brand-new job may be admitted.
type Generation struct {
	ID      uint64
	Tenant  string
	Retired bool
	QoS     policy.Tenant
	Lanes   map[policy.Class]policy.Lane
	t       *tenant
}

// GKey names a job record inside a single generation. On the wire the job
// identity stays Key{Tenant, ID}; the generation is selected by the session
// that sent the request.
type GKey struct {
	Gen uint64
	Key Key
}

// Retirement describes a generation detached while it still holds work.
type Retirement struct {
	Tenant     string `json:"tenant"`
	Generation uint64 `json:"generation"`
	Waiting    int    `json:"waiting"`
	Running    int    `json:"running"`
}

func (g *Generation) recordKey(id string) GKey {
	return GKey{Gen: g.ID, Key: Key{Tenant: g.Tenant, ID: id}}
}

// newGenerationLocked allocates a generation and freezes the effective lane
// limits of the policy document that creates it. The caller holds s.mu.
func (s *Scheduler) newGenerationLocked(name string, cfg policy.Config) *Generation {
	s.genSeq++
	qos := cfg.Tenants[name]
	qos.Lanes = cloneLaneMap(qos.Lanes)
	g := &Generation{
		ID:     s.genSeq,
		Tenant: name,
		QoS:    qos,
		Lanes:  make(map[policy.Class]policy.Lane, len(policy.Classes())),
		t:      newTenant(s.floor),
	}
	for _, class := range policy.Classes() {
		g.Lanes[class] = cfg.Lane(name, class)
	}
	return g
}

func cloneLaneMap(in map[policy.Class]policy.Lane) map[policy.Class]policy.Lane {
	if len(in) == 0 {
		return nil
	}
	out := make(map[policy.Class]policy.Lane, len(in))
	for class, lane := range in {
		out[class] = lane
	}
	return out
}

// tenantLimits returns the scheduling limits for a generation. Active
// generations follow every policy revision; retired generations keep the
// limits they were created with so the old tenant drains predictably.
func (s *Scheduler) tenantLimits(g *Generation) policy.Tenant {
	if g.Retired {
		return g.QoS
	}
	return s.cfg.Tenants[g.Tenant]
}

func (s *Scheduler) laneLimits(g *Generation, class policy.Class) policy.Lane {
	if g.Retired {
		return g.Lanes[class]
	}
	return s.cfg.Lane(g.Tenant, class)
}

// generationForScope resolves the generation bound to a work connection.
// A zero generation selects the currently active generation of the name, which
// keeps the legacy Key-based entry points working.
func (s *Scheduler) generationForScope(scope Scope) (*Generation, error) {
	if scope.Generation == 0 {
		gid, ok := s.current[scope.Tenant]
		if !ok {
			return nil, &Failure{Code: "unknown_tenant", Detail: "tenant is not configured"}
		}
		return s.gens[gid], nil
	}
	g := s.gens[scope.Generation]
	if g == nil || g.Tenant != scope.Tenant {
		return nil, &Failure{Code: "session_generation", Detail: "session is bound to an unknown tenant generation"}
	}
	return g, nil
}

// adminGeneration resolves an operations-plane identity. An explicit
// generation pins the lookup; otherwise the active generation wins, and while
// the name is absent from policy the newest retired generation is used so an
// operator can still inspect the draining old customer.
func (s *Scheduler) adminGeneration(key Key, generation uint64) (*Generation, error) {
	if generation != 0 {
		g := s.gens[generation]
		if g == nil || g.Tenant != key.Tenant {
			return nil, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
		}
		return g, nil
	}
	if gid, ok := s.current[key.Tenant]; ok {
		return s.gens[gid], nil
	}
	var newest *Generation
	for _, id := range s.genOrder {
		g := s.gens[id]
		if g.Tenant == key.Tenant && g.Retired && (newest == nil || g.ID > newest.ID) {
			newest = g
		}
	}
	if newest != nil {
		return newest, nil
	}
	return nil, &Failure{Code: "unknown_tenant", Detail: "tenant is not configured"}
}

// SubmitScope admits work on behalf of a connection bound to one generation.
func (s *Scheduler) SubmitScope(scope Scope, id string, spec work.Spec) (Receipt, error) {
	key := Key{Tenant: scope.Tenant, ID: id}
	if !policy.ValidTenant(key.Tenant) || !policy.ValidJob(key.ID) {
		return Receipt{}, &Failure{Code: "invalid_job", Detail: "invalid tenant or job identifier"}
	}
	if err := spec.Validate(); err != nil {
		return Receipt{}, &Failure{Code: "invalid_work", Detail: err.Error()}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.generationForScope(scope)
	if err != nil {
		return Receipt{}, err
	}
	gk := g.recordKey(id)
	if previous := s.records[gk]; previous != nil {
		if previous.job.Spec != spec {
			return Receipt{}, &Failure{Code: "job_conflict", Detail: "job identifier has different work"}
		}
		return Receipt{Job: copyJob(previous.job), Duplicate: true}, nil
	}
	if g.Retired {
		return Receipt{}, &Failure{Code: "tenant_retired", Detail: "the tenant name was replaced by a new generation; this connection keeps reading its old jobs but cannot submit new work; open a new connection for the new customer"}
	}
	if s.draining {
		return Receipt{}, &Failure{Code: "draining", Detail: "the node is closing"}
	}
	tenantQoS := s.tenantLimits(g)
	laneQoS := s.laneLimits(g, spec.Class)
	l := g.t.lanes[spec.Class]
	if err := s.admission(g.t, l, tenantQoS.Queued, laneQoS.Queued); err != nil {
		return Receipt{}, err
	}
	s.serial++
	item := &entry{gen: g, job: Job{
		Key: key, Generation: g.ID, Serial: s.serial, Spec: spec, State: Queued,
		Accepted: s.now(), AcceptedRevision: s.revision,
	}}
	s.enqueue(g.t, l, item)
	s.records[gk] = item
	s.emit("accepted", item.job.Accepted, item.job)
	s.notify()
	return Receipt{Job: copyJob(item.job)}, nil
}

// JobScope returns a job from the connection's own generation namespace.
func (s *Scheduler) JobScope(scope Scope, id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.generationForScope(scope)
	if err != nil {
		return Job{}, err
	}
	if item := s.records[g.recordKey(id)]; item != nil {
		return copyJob(item.job), nil
	}
	return Job{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
}

// JobAdmin resolves an operations-plane job, optionally pinned to a generation.
func (s *Scheduler) JobAdmin(key Key, generation uint64) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.adminGeneration(key, generation)
	if err != nil {
		return Job{}, err
	}
	if item := s.records[g.recordKey(key.ID)]; item != nil {
		return copyJob(item.job), nil
	}
	return Job{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
}

// AwaitScope waits for a job in the bound generation to reach a terminal state.
func (s *Scheduler) AwaitScope(ctx context.Context, scope Scope, id string) (Job, error) {
	s.mu.Lock()
	g, err := s.generationForScope(scope)
	if err != nil {
		s.mu.Unlock()
		return Job{}, err
	}
	item := s.records[g.recordKey(id)]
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

// ListScope pages through the bound generation's retained jobs.
func (s *Scheduler) ListScope(scope Scope, class policy.Class, state State, after uint64, limit int) Page {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.generationForScope(scope)
	if err != nil {
		return Page{Revision: s.revision}
	}
	matching := make([]Job, 0)
	for gk, item := range s.records {
		if gk.Gen != g.ID || item.job.Serial <= after {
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

// RetiredGenerations returns snapshots of every detached generation still
// known to the scheduler, ordered by creation.
func (s *Scheduler) RetiredGenerations() []*Generation {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Generation, 0)
	for _, id := range s.genOrder {
		if g := s.gens[id]; g != nil && g.Retired {
			out = append(out, g)
		}
	}
	return out
}

// TakeRetirements drains the retirement batch produced by the last Update.
func (s *Scheduler) TakeRetirements() []Retirement {
	s.mu.Lock()
	defer s.mu.Unlock()
	batch := s.lastRetirements
	s.lastRetirements = nil
	return batch
}

func (s *Scheduler) emitTenantEvent(kind string, at time.Time, r Retirement) {
	if s.tenantEvent == nil {
		return
	}
	s.tenantEvent(kind, at, r.Tenant, r.Generation)
}
