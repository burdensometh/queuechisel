package observe

import (
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
)

type Event struct {
	Sequence        uint64       `json:"sequence"`
	Time            time.Time    `json:"time"`
	Kind            string       `json:"kind"`
	Tenant          string       `json:"tenant,omitempty"`
	Class           policy.Class `json:"class,omitempty"`
	Serial          uint64       `json:"serial,omitempty"`
	JobID           string       `json:"job_id,omitempty"`
	State           queue.State  `json:"state,omitempty"`
	LeaseRevision   uint64       `json:"lease_revision,omitempty"`
	Version         uint64       `json:"version,omitempty"`
	Session         uint64       `json:"session,omitempty"`
	Units           int          `json:"units,omitempty"`
	InputGeneration uint64       `json:"input_generation,omitempty"`
	Message         string       `json:"message,omitempty"`
}

type ring struct {
	data []Event
	next uint64
}

type Events struct {
	First  uint64  `json:"first_available"`
	Last   uint64  `json:"last_available"`
	Next   uint64  `json:"next"`
	Missed uint64  `json:"missed"`
	More   bool    `json:"more"`
	Items  []Event `json:"items"`
}

func newRing(limit int) ring {
	return ring{data: make([]Event, min(max(limit, MinEvents), MaxEvents))}
}

func (r *ring) append(event Event) {
	r.next++
	event.Sequence = r.next
	r.data[(r.next-1)%uint64(len(r.data))] = event
}

func (l *Ledger) Event(event Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events.append(event)
}

func (l *Ledger) Events(after uint64, amount int, tenant string) Events {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.events.page(after, amount, tenant)
}

func (r *ring) page(after uint64, amount int, tenant string) Events {
	amount = min(max(amount, 1), 512)
	out := Events{
		Next: after, Last: r.next, Items: make([]Event, 0, amount),
	}
	if r.next == 0 {
		return out
	}
	out.First = r.next - min(r.next, uint64(len(r.data))) + 1
	if after >= r.next {
		return out
	}
	start := after + 1
	if start < out.First {
		out.Missed = out.First - start
		start = out.First
	}
	for seq := start; seq <= r.next; seq++ {
		e := r.data[(seq-1)%uint64(len(r.data))]
		if tenant != "" && e.Tenant != tenant {
			out.Next = seq
			continue
		}
		if len(out.Items) == amount {
			out.More = true
			break
		}
		out.Items = append(out.Items, e)
		out.Next = seq
	}
	return out
}
