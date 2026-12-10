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

// Drain is the immediate shutdown drain. It closes admission, settles every
// job still waiting for a lease as Canceled and cancels every active lease so
// workers return and discard staged artifacts. When a deadline-bounded drain
// is already armed, this escalates it: the deadline is effectively reached
// now rather than waiting for the timer.
func (s *Scheduler) Drain() []Transition {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
	if s.drain == nil {
		s.drain = &DrainInfo{Draining: true, Phase: DrainFinalizing, StartedAt: s.now()}
	} else if s.drain.Phase == DrainGrace {
		// Escalate an armed grace drain to its deadline action; a drain that
		// already reached Complete must keep that terminal phase.
		s.drain.Phase = DrainFinalizing
	}
	var canceled []Transition
	for _, name := range s.names {
		t := s.tenants[name]
		if t == nil {
			continue
		}
		for _, l := range t.lanes {
			for l.waiting.Len() > 0 {
				head := l.waiting.Front()
				item := head.Value.(*entry)
				s.remove(t, l, item)
				item.job.Reason = DrainReasonQueued
				item.job.Error = DrainQueuedDetail
				canceled = append(canceled, s.finish(item, Canceled))
			}
		}
	}
	for _, item := range s.active {
		if item.job.State != Running {
			continue
		}
		item.job.State = Canceling
		item.job.Reason = DrainReasonDeadline
		item.job.Error = DrainDeadlineDetail
		if item.stop != nil {
			item.stop()
		}
		s.emit("cancel_requested", s.now(), item.job)
		s.drain.ForcedCanceled++
	}
	s.notify()
	return canceled
}
