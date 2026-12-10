package queue

import (
	"context"
	"sort"

	"queuechisel/internal/policy"
)

const strideScale int64 = 1024

type choice struct {
	name         string
	gen          *Generation
	tenant       *tenant
	lane         *lane
	item         *entry
	tenantFinish int64
	laneFinish   int64
}

func weightedCost(cost int64, weight int) int64 {
	return (strideScale*cost + int64(weight) - 1) / int64(weight)
}

func (s *Scheduler) Take(ctx context.Context, worker int) (Lease, bool) {
	for {
		s.mu.Lock()
		if s.draining || ctx.Err() != nil {
			s.mu.Unlock()
			return Lease{}, false
		}
		if s.running < s.cfg.Parallel {
			if best := s.pick(); best.item != nil {
				lease := s.grant(ctx, worker, best)
				s.mu.Unlock()
				return lease, true
			}
		}
		next := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return Lease{}, false
		case <-next:
		}
	}
}

// pick selects the earliest weighted virtual finish across every generation.
// Active generations use the live policy limits; retired generations use the
// limits frozen at retirement. All of them draw from the same node-wide
// parallel budget, so both generations' running slots count toward the cap.
func (s *Scheduler) pick() choice {
	var best choice
	for _, name := range s.names {
		g := s.gens[s.current[name]]
		if g == nil {
			continue
		}
		best = s.consider(g, best)
	}
	retired := make([]uint64, 0)
	for _, id := range s.genOrder {
		if g := s.gens[id]; g != nil && g.Retired {
			retired = append(retired, id)
		}
	}
	sort.Slice(retired, func(i, j int) bool { return retired[i] < retired[j] })
	for _, id := range retired {
		best = s.consider(s.gens[id], best)
	}
	return best
}

func (s *Scheduler) consider(g *Generation, best choice) choice {
	t := g.t
	limits := s.tenantLimits(g)
	if t.waiting == 0 || t.running >= limits.Active {
		return best
	}
	next := s.pickLane(g, t)
	if next.item == nil {
		return best
	}
	next.name = g.Tenant
	next.gen = g
	next.tenant = t
	next.tenantFinish = t.service + weightedCost(next.item.job.Spec.Cost(), limits.Weight)
	if best.item == nil || earlier(next.tenantFinish, next.item, best.tenantFinish, best.item) {
		best = next
	}
	return best
}

func (s *Scheduler) pickLane(g *Generation, t *tenant) choice {
	var best choice
	for _, class := range policy.Classes() {
		l := t.lanes[class]
		limits := s.laneLimits(g, class)
		head := l.waiting.Front()
		if head == nil || l.running >= limits.Active {
			continue
		}
		item := head.Value.(*entry)
		finish := l.service + weightedCost(item.job.Spec.Cost(), limits.Weight)
		if best.item == nil || earlier(finish, item, best.laneFinish, best.item) {
			best = choice{lane: l, item: item, laneFinish: finish}
		}
	}
	return best
}

func earlier(finish int64, item *entry, bestFinish int64, best *entry) bool {
	return finish < bestFinish || (finish == bestFinish && item.job.Serial < best.job.Serial)
}

func (s *Scheduler) grant(ctx context.Context, worker int, best choice) Lease {
	s.remove(best.tenant, best.lane, best.item)
	s.running++
	best.tenant.running++
	best.lane.running++
	best.tenant.service = best.tenantFinish
	best.lane.service = best.laneFinish
	s.advanceFloors(best)
	item := best.item
	item.job.State = Running
	item.job.Generation = best.gen.ID
	item.job.Charge = item.job.Spec.Cost()
	now := s.now()
	item.job.Started = &now
	item.job.Worker = worker
	item.job.LeaseRevision = s.revision
	leaseCtx, stop := context.WithCancel(ctx)
	item.stop = stop
	s.active[item.job.Serial] = item
	s.emit("started", now, item.job)
	return Lease{
		Key: item.job.Key, Generation: item.job.Generation, Serial: item.job.Serial, Worker: worker,
		Spec: item.job.Spec, Revision: s.revision, Context: leaseCtx,
	}
}

func (s *Scheduler) advanceFloors(best choice) {
	tenantMin := best.tenantFinish
	for _, g := range s.gens {
		t := g.t
		if t.waiting != 0 {
			tenantMin = min(tenantMin, t.service)
		}
	}
	s.floor = max(s.floor, tenantMin)
	laneMin := best.laneFinish
	for _, l := range best.tenant.lanes {
		if l.waiting.Len() != 0 {
			laneMin = min(laneMin, l.service)
		}
	}
	best.tenant.floor = max(best.tenant.floor, laneMin)
}
