package queue

import (
	"context"
	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

const strideScale int64 = 1024

type choice struct {
	name         string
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

func (s *Scheduler) pick() choice {
	var best choice
	for _, name := range s.names {
		t := s.tenants[name]
		limits := s.cfg.Tenants[name]
		if t.waiting == 0 || t.running >= limits.Active {
			continue
		}
		next := s.pickLane(name, t)
		if next.item == nil {
			continue
		}
		next.name = name
		next.tenant = t
		next.tenantFinish = t.service + weightedCost(next.item.job.Spec.Cost(), limits.Weight)
		if best.item == nil || earlier(next.tenantFinish, next.item, best.tenantFinish, best.item) {
			best = next
		}
	}
	return best
}

func (s *Scheduler) pickLane(name string, t *tenant) choice {
	var best choice
	for _, class := range policy.Classes() {
		l := t.lanes[class]
		limits := s.cfg.Lane(name, class)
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
	item.job.Charge = item.job.Spec.Cost()
	now := s.now()
	item.job.Started = &now
	item.job.Worker = worker
	item.job.LeaseRevision = s.revision
	item.job.Attempts++
	item.job.Progress = work.Progress{}
	item.job.Error = ""
	item.job.Ended = nil
	leaseCtx, stop := context.WithCancel(ctx)
	item.stop = stop
	s.active[item.job.Serial] = item
	s.emit("started", now, item.job)
	return Lease{
		Key: item.job.Key, Serial: item.job.Serial, Worker: worker,
		Spec: item.job.Spec, Revision: s.revision, Context: leaseCtx,
	}
}

func (s *Scheduler) advanceFloors(best choice) {
	tenantMin := best.tenantFinish
	for _, t := range s.tenants {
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
