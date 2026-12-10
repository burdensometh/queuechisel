package queue

import (
	"errors"
	"queuechisel/internal/work"
)

type Publish func() (Artifact, error)

func (s *Scheduler) Progress(lease Lease, progress work.Progress) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := s.lookup(lease)
	if item == nil || !progress.ValidFor(item.job.Spec) || progress.Units < item.job.Progress.Units {
		return false
	}
	item.job.Progress = progress
	return true
}

func (s *Scheduler) lookup(lease Lease) *entry {
	item := s.active[lease.Serial]
	if item == nil || item.job.Key != lease.Key || item.job.LeaseRevision != lease.Revision || item.job.Worker != lease.Worker {
		return nil
	}
	return item
}

func (s *Scheduler) Finish(lease Lease, runError error, publish Publish) (Transition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := s.lookup(lease)
	if item == nil {
		return Transition{}, errors.New("cannot finish a stale work lease")
	}
	phase := Succeeded
	switch {
	case item.job.State == Canceling || lease.Context.Err() != nil:
		phase = Canceled
	case runError != nil:
		phase = Failed
		item.job.Error = runError.Error()
	case item.job.Progress.Units != item.job.Spec.Units:
		phase = Failed
		item.job.Error = "executor returned before completing all units"
	case publish == nil:
		phase = Failed
		item.job.Error = "executor returned without an artifact"
	default:
		artifact, err := publish()
		if err != nil {
			phase = Failed
			item.job.Error = err.Error()
		} else {
			item.job.Artifact = &artifact
		}
	}
	if phase == Canceled {
		// The execution has returned and the slot is still held until
		// release(); only now may the estimate be replaced by the work
		// actually completed. The lease settles exactly once.
		s.settleCanceled(item)
	}
	s.release(item)
	result := s.finish(item, phase)
	s.notify()
	return result, nil
}

func (s *Scheduler) release(item *entry) {
	t := s.tenants[item.job.Tenant]
	l := t.lanes[item.job.Spec.Class]
	delete(s.active, item.job.Serial)
	item.stop()
	item.stop = nil
	l.running--
	t.running--
	s.running--
}

func (s *Scheduler) finish(item *entry, state State) Transition {
	now := s.now()
	item.job.Ended = &now
	item.job.State = state
	s.terminal.PushBack(item)
	s.emit("finished", now, item.job)
	return Transition{Job: copyJob(item.job), Evicted: s.trim(), Changed: true}
}

func (s *Scheduler) trim() []Job {
	var evicted []Job
	for s.terminal.Len() > s.cfg.Retained {
		head := s.terminal.Front()
		old := head.Value.(*entry)
		delete(s.records, old.job.Key)
		s.terminal.Remove(head)
		if old.job.Artifact != nil {
			evicted = append(evicted, copyJob(old.job))
		}
	}
	return evicted
}

func (s *Scheduler) Cancel(key Key) (Transition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := s.records[key]
	if item == nil {
		return Transition{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
	}
	switch item.job.State {
	case Queued:
		t := s.tenants[key.Tenant]
		s.remove(t, t.lanes[item.job.Spec.Class], item)
		result := s.finish(item, Canceled)
		s.notify()
		return result, nil
	case Running:
		item.job.State = Canceling
		item.stop()
		s.emit("cancel_requested", s.now(), item.job)
		s.notify()
		return Transition{Job: copyJob(item.job), Changed: true}, nil
	default:
		return Transition{Job: copyJob(item.job)}, nil
	}
}

func (s *Scheduler) Drain() []Transition {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return nil
	}
	s.draining = true
	var canceled []Transition
	for _, name := range s.names {
		t := s.tenants[name]
		for _, l := range t.lanes {
			for head := l.waiting.Front(); head != nil; head = l.waiting.Front() {
				item := head.Value.(*entry)
				s.remove(t, l, item)
				canceled = append(canceled, s.finish(item, Canceled))
			}
		}
	}
	for _, item := range s.active {
		if item.job.State == Running {
			item.job.State = Canceling
			item.stop()
		}
	}
	s.notify()
	return canceled
}

// leaseAccount is the frozen price of one grant. The virtual-service clocks
// received exactly tenantCharge and laneCharge, computed with the weights in
// force when the lease was issued. Cancellation settlement re-prices those
// same increments against measured work and never re-reads the current
// policy, so a weight change interleaved with the cancellation cannot alter
// the old lease and every lease is reconciled at most once.
type leaseAccount struct {
	estimated    int64
	tenantWeight int
	laneWeight   int
	tenantCharge int64
	laneCharge   int64
	settled      bool
}

// settledIncrement prices the completed fraction of a granted lease in the
// scheduler's scaled virtual-service domain: ceil(1024 * estimated *
// done / (total * weight)). At full completion it is identical to the grant
// increment produced by weightedCost, so a cancellation that raced a fully
// finished job leaves the clocks untouched.
func settledIncrement(estimated int64, done, total uint64, weight int, granted int64) int64 {
	if total == 0 || done == 0 {
		return 0
	}
	if done >= total {
		return granted
	}
	numerator := strideScale * estimated * int64(done)
	denominator := int64(total) * int64(weight)
	return (numerator + denominator - 1) / denominator
}

// settleCanceled replaces the whole-item grant increments on the tenant and
// class virtual-service clocks with the increments for the work actually
// measured. It runs under the scheduler lock from Finish, which is the only
// path that removes the lease from the active map; the settled flag makes
// the one-shot contract explicit.
func (s *Scheduler) settleCanceled(item *entry) {
	account := &item.account
	if account.settled {
		return
	}
	account.settled = true
	done := item.job.Progress.CompletedWork(item.job.Spec)
	total := item.job.Spec.WorkTotal()

	var tenantActual, laneActual int64
	tenant := s.tenants[item.job.Tenant]
	var lane *lane
	if tenant != nil {
		lane = tenant.lanes[item.job.Spec.Class]
	}
	if tenant != nil && account.tenantCharge != 0 {
		tenantActual = settledIncrement(account.estimated, done, total, account.tenantWeight, account.tenantCharge)
		tenant.service += tenantActual - account.tenantCharge
	}
	if lane != nil && account.laneCharge != 0 {
		laneActual = settledIncrement(account.estimated, done, total, account.laneWeight, account.laneCharge)
		lane.service += laneActual - account.laneCharge
	}
	item.job.Settlement = &Settlement{
		EstimatedCost: account.estimated,
		CompletedWork: done,
		TotalWork:     total,
		TenantWeight:  account.tenantWeight,
		LaneWeight:    account.laneWeight,
		TenantCharge:  tenantActual,
		LaneCharge:    laneActual,
		TenantRefund:  account.tenantCharge - tenantActual,
		LaneRefund:    account.laneCharge - laneActual,
	}
}
