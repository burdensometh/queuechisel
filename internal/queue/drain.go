package queue

import (
	"context"
	"time"
)

// Drain bounds accepted deadlines and observation lingers. The HTTP and CLI
// layers share these limits so a drain can never be armed with an absurd
// horizon.
const (
	DefaultDrainDeadline = 5 * time.Second
	MinDrainDeadline     = time.Millisecond
	MaxDrainDeadline     = 10 * time.Minute
	DefaultDrainLinger   = 500 * time.Millisecond
	MaxDrainLinger       = 30 * time.Second
)

// Drain detail strings accompany the machine-readable Reason on jobs that a
// drain terminalizes.
const (
	DrainQueuedDetail   = "drain started: job canceled before a lease was granted"
	DrainDeadlineDetail = "drain deadline reached: active lease canceled"
)

// BeginDrain enters the deadline-bounded drain.
//
// Admission of new work stops immediately (Submit, policy replacement and new
// sessions observe the draining flag). Every job still waiting for a
// workstation is removed from its lane and settled as Canceled so the bound
// tenant connection can read an explicit terminal state. Leases already
// granted are deliberately left running: they may finish and publish before
// the deadline. The returned transitions carry evicted terminal jobs whose
// artifacts the node should drop.
//
// BeginDrain is idempotent: a second call with the same scheduler returns the
// current drain state and no transitions.
func (s *Scheduler) BeginDrain(deadline time.Time, deadlineMS int64, linger time.Duration) (DrainInfo, []Transition, error) {
	if d := time.Until(deadline); d < MinDrainDeadline || d > MaxDrainDeadline {
		return DrainInfo{}, nil, &Failure{Code: "invalid_request", Detail: "drain deadline must be between 1ms and 10m in the future"}
	}
	if linger < 0 || linger > MaxDrainLinger {
		return DrainInfo{}, nil, &Failure{Code: "invalid_request", Detail: "drain linger must be between 0 and 30s"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drain != nil {
		return s.drainViewLocked(), nil, nil
	}
	s.draining = true
	info := &DrainInfo{
		Draining:   true,
		Phase:      DrainGrace,
		StartedAt:  s.now(),
		Deadline:   deadline,
		DeadlineMS: deadlineMS,
		LingerMS:   linger.Milliseconds(),
	}
	var transitions []Transition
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
				item.job.State = Canceled
				item.job.Reason = DrainReasonQueued
				item.job.Error = DrainQueuedDetail
				transition := s.finish(item, Canceled)
				transitions = append(transitions, transition)
				info.QueuedCanceled++
			}
		}
	}
	info.Active = s.running
	info.Queued = s.waiting
	s.drain = info
	s.notify()
	return s.drainViewLocked(), transitions, nil
}

// ExpireDrain enforces the deadline: every lease still active is moved to
// Canceling and its execution context is canceled. Workers return promptly
// and Finish settles the jobs as Canceled (discarding any staged artifact).
// It is safe to call when no lease remains.
func (s *Scheduler) ExpireDrain() DrainInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
	if s.drain == nil {
		s.drain = &DrainInfo{Draining: true, Phase: DrainFinalizing, StartedAt: s.now()}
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
	s.drain.Phase = DrainFinalizing
	s.drain.Active = s.running
	s.drain.Queued = s.waiting
	s.notify()
	return s.drainViewLocked()
}

// CompleteDrain marks the drain finished once every worker has returned and
// every job is terminal.
func (s *Scheduler) CompleteDrain() DrainInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drain == nil {
		s.drain = &DrainInfo{Draining: true}
	}
	now := s.now()
	s.drain.Phase = DrainComplete
	s.drain.CompletedAt = &now
	s.drain.Active = s.running
	s.drain.Queued = s.waiting
	return s.drainViewLocked()
}

// DrainStatus returns the current drain state. The boolean reports whether a
// drain has ever been armed on this scheduler.
func (s *Scheduler) DrainStatus() (DrainInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drain == nil {
		return DrainInfo{}, false
	}
	return s.drainViewLocked(), true
}

// Draining reports whether admissions are currently closed.
func (s *Scheduler) Draining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// WaitIdle blocks until no lease is active or the context expires. It is
// driven by the scheduler change channel, so settlement wakes it immediately.
func (s *Scheduler) WaitIdle(ctx context.Context) error {
	s.mu.Lock()
	for s.running > 0 {
		next := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-next:
		}
		s.mu.Lock()
	}
	s.mu.Unlock()
	return nil
}

func (s *Scheduler) drainViewLocked() DrainInfo {
	if s.drain == nil {
		return DrainInfo{}
	}
	view := *s.drain
	view.Active = s.running
	view.Queued = s.waiting
	if view.CompletedAt != nil {
		ended := *view.CompletedAt
		view.CompletedAt = &ended
	}
	return view
}
