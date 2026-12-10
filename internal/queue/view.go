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
		Active:   make([]Job, 0, len(s.active)),
	}
	if s.drain != nil {
		info := s.drainViewLocked()
		out.Drain = &info
	}
	for _, name := range s.names {
		out.Tenants = append(out.Tenants, s.tenantView(name, s.tenants[name]))
	}
	for _, item := range s.active {
		out.Active = append(out.Active, copyJob(item.job))
	}
	sort.Slice(out.Active, func(i, j int) bool { return out.Active[i].Serial < out.Active[j].Serial })
	return out
}

func (s *Scheduler) tenantView(name string, t *tenant) TenantView {
	limit := s.cfg.Tenants[name]
	limit.Lanes = maps.Clone(limit.Lanes)
	v := TenantView{
		Name: name, QoS: limit, Queued: t.waiting, Active: t.running, Charged: t.service,
		Lanes: make([]LaneView, 0, len(policy.Classes())),
	}
	for _, class := range policy.Classes() {
		l := t.lanes[class]
		q := s.cfg.Lane(name, class)
		lv := LaneView{Class: class, QoS: q, Queued: l.waiting.Len(), Active: l.running, Charged: l.service}
		if head := l.waiting.Front(); head != nil {
			job := copyJob(head.Value.(*entry).job)
			lv.Head = &job
			lv.Blocked = s.blocked(t, l, limit, q)
		}
		v.Lanes = append(v.Lanes, lv)
	}
	return v
}

func (s *Scheduler) blocked(t *tenant, l *lane, limits policy.Tenant, qos policy.Lane) string {
	switch {
	case s.draining:
		return "draining"
	case l.running >= qos.Active:
		return "lane_capacity"
	case t.running >= limits.Active:
		return "tenant_capacity"
	case s.running >= s.cfg.Parallel:
		return "node_capacity"
	default:
		return ""
	}
}
