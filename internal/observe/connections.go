package observe

import (
	"sort"
	"time"
)

type Session struct {
	ID          uint64    `json:"id"`
	Tenant      string    `json:"tenant,omitempty"`
	Generation  uint64    `json:"generation,omitempty"`
	Connected   time.Time `json:"connected"`
	LastRequest time.Time `json:"last_request,omitempty"`
	Requests    uint64    `json:"requests"`
	Rejected    uint64    `json:"rejected"`
	InputBytes  uint64    `json:"input_bytes"`
	OutputBytes uint64    `json:"output_bytes"`
}

type Connections struct {
	Accepted    uint64    `json:"accepted"`
	Closed      uint64    `json:"closed"`
	Refused     uint64    `json:"refused"`
	Current     int       `json:"current"`
	Requests    uint64    `json:"requests"`
	Rejected    uint64    `json:"rejected"`
	InputBytes  uint64    `json:"input_bytes"`
	OutputBytes uint64    `json:"output_bytes"`
	ServiceTime Delay     `json:"service_time"`
	Active      []Session `json:"active,omitempty"`
}

type connectionBook struct {
	counters Connections
	active   map[uint64]Session
}

func (l *Ledger) Open(at time.Time, id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.connections.active[id]; exists {
		return
	}
	l.connections.counters.Accepted++
	l.connections.active[id] = Session{ID: id, Connected: at}
	l.events.append(Event{Kind: "connection_open", Time: at, Session: id})
}

func (l *Ledger) Refuse(at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.connections.counters.Refused++
	l.events.append(Event{Kind: "connection_refused", Time: at})
}

func (l *Ledger) Bind(at time.Time, id uint64, tenant string, generation uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	session, ok := l.connections.active[id]
	if !ok || session.Tenant != "" {
		return
	}
	session.Tenant = tenant
	session.Generation = generation
	l.connections.active[id] = session
	l.events.append(Event{Kind: "connection_bound", Time: at, Session: id, Tenant: tenant, Generation: generation})
}

func (l *Ledger) Close(at time.Time, id uint64, reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	session, ok := l.connections.active[id]
	if !ok {
		return
	}
	delete(l.connections.active, id)
	l.connections.counters.Closed++
	l.events.append(Event{Kind: "connection_close", Time: at, Session: id, Tenant: session.Tenant, Message: reason})
}

func (l *Ledger) Request(at time.Time, id uint64, elapsed time.Duration, input, output int, rejected bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := &l.connections
	session, ok := b.active[id]
	if !ok {
		return
	}
	session.LastRequest = at
	session.Requests++
	session.InputBytes += uint64(input)
	session.OutputBytes += uint64(output)
	b.counters.Requests++
	b.counters.InputBytes += uint64(input)
	b.counters.OutputBytes += uint64(output)
	b.counters.ServiceTime.Add(elapsed)
	if rejected {
		session.Rejected++
		b.counters.Rejected++
	}
	b.active[id] = session
}

func (b *connectionBook) snapshot(activeList bool) Connections {
	copy := b.counters
	copy.Current = len(b.active)
	if activeList {
		copy.Active = make([]Session, 0, len(b.active))
		for _, session := range b.active {
			copy.Active = append(copy.Active, session)
		}
		sort.Slice(copy.Active, func(i, j int) bool { return copy.Active[i].ID < copy.Active[j].ID })
	}
	return copy
}
