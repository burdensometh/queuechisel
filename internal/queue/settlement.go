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
	s.release(item)
	result := s.finish(item, phase)
	s.notify()
	return result, nil
}

func (s *Scheduler) release(item *entry) {
	// Counters live on the entry's own generation. Using the tenant name here
	// would decrement the replacement generation after an online swap.
	t := item.gen.t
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
		delete(s.records, old.gen.recordKey(old.job.ID))
		s.terminal.Remove(head)
		if old.job.Artifact != nil {
			evicted = append(evicted, copyJob(old.job))
		}
	}
	return evicted
}

// Cancel is the legacy Key-based cancel against the active generation.
func (s *Scheduler) Cancel(key Key) (Transition, error) {
	return s.CancelScope(Scope{Tenant: key.Tenant}, key.ID)
}

// CancelScope cancels a job inside the connection's bound generation. Queued
// jobs end immediately; running jobs enter canceling and hold their slot until
// the executor returns.
func (s *Scheduler) CancelScope(scope Scope, id string) (Transition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, err := s.generationForScope(scope)
	if err != nil {
		return Transition{}, err
	}
	item := s.records[g.recordKey(id)]
	if item == nil {
		return Transition{}, &Failure{Code: "job_missing", Detail: "job is unknown or its receipt expired"}
	}
	switch item.job.State {
	case Queued:
		t := g.t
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
	// Every generation, active and retired, gives up its queued work. Running
	// leases below are signaled through their contexts and finish normally.
	for _, gid := range s.genOrder {
		g := s.gens[gid]
		for _, l := range g.t.lanes {
			for l.waiting.Front() != nil {
				head := l.waiting.Front()
				item := head.Value.(*entry)
				s.remove(g.t, l, item)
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
