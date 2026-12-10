package queue

import (
	"maps"
	"queuechisel/internal/policy"
	"sort"
)

func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Snapshot{
		Revision: s.revision,
		Draining: s.draining,
		Parallel: s.cfg.Parallel,
		Queued:   s.waiting,
		Running:  s.running,
		Retained: s.terminal.Len(),
		AsOf:     s.now(),
		Tenants:  make([]TenantView, 0, len(s.names)),
		Retired:  make([]TenantView, 0),
		Active:   make([]Job, 0, len(s.active)),
	}
	for _, name := range s.names {
		g := s.gens[s.current[name]]
		if g == nil {
			continue
		}
		out.Tenants = append(out.Tenants, s.tenantView(g))
	}
	for _, id := range s.genOrder {
		g := s.gens[id]
		if g != nil && g.Retired {
			out.Retired = append(out.Retired, s.tenantView(g))
		}
	}
	for _, item := range s.active {
		out.Active = append(out.Active, copyJob(item.job))
	}
	sort.Slice(out.Active, func(i, j int) bool { return out.Active[i].Serial < out.Active[j].Serial })
	return out
}

func (s *Scheduler) tenantView(g *Generation) TenantView {
	name := g.Tenant
	limit := s.tenantLimits(g)
	limit.Lanes = maps.Clone(limit.Lanes)
	v := TenantView{
		Name: name, Generation: g.ID, Retired: g.Retired, QoS: limit,
		Queued: g.t.waiting, Active: g.t.running, Charged: g.t.service,
		Lanes: make([]LaneView, 0, len(policy.Classes())),
	}
	for _, class := range policy.Classes() {
		l := g.t.lanes[class]
		q := s.laneLimits(g, class)
		lv := LaneView{Class: class, QoS: q, Queued: l.waiting.Len(), Active: l.running, Charged: l.service}
		if head := l.waiting.Front(); head != nil {
			job := copyJob(head.Value.(*entry).job)
			lv.Head = &job
			lv.Blocked = s.blocked(g, l, limit, q)
		}
		v.Lanes = append(v.Lanes, lv)
	}
	return v
}

func (s *Scheduler) blocked(g *Generation, l *lane, limits policy.Tenant, qos policy.Lane) string {
	switch {
	case s.draining:
		return "draining"
	case l.running >= qos.Active:
		return "lane_capacity"
	case g.t.running >= limits.Active:
		return "tenant_capacity"
	case s.running >= s.cfg.Parallel:
		return "node_capacity"
	default:
		return ""
	}
}
