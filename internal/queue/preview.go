package queue

import (
	"queuechisel/internal/policy"
	"sort"
)

type Preview struct {
	BasedOn          uint64          `json:"based_on"`
	Predicted        uint64          `json:"predicted"`
	Changes          []policy.Change `json:"changes"`
	Node             LimitsPreview   `json:"node"`
	Tenants          []TenantPreview `json:"tenants"`
	Retirements      []Retirement    `json:"retirements,omitempty"`
	ExpiringReceipts int             `json:"expiring_receipts"`
}

type LimitsPreview struct {
	Active           int  `json:"active"`
	Queued           int  `json:"queued"`
	ActiveLimit      int  `json:"active_limit"`
	QueueLimit       int  `json:"queue_limit"`
	ActiveOverage    int  `json:"active_overage"`
	QueueOverage     int  `json:"queue_overage"`
	AdmissionBlocked bool `json:"admission_blocked"`
}

type TenantPreview struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation,omitempty"`
	Retired    bool   `json:"retired,omitempty"`
	LimitsPreview
	Lanes []LanePreview `json:"lanes"`
}

type LanePreview struct {
	Class policy.Class `json:"class"`
	LimitsPreview
	HeadSerial           uint64 `json:"head_serial,omitempty"`
	HeadAcceptedRevision uint64 `json:"head_accepted_revision,omitempty"`
	EligibleWhenSlotFree bool   `json:"eligible_when_slot_free"`
	Parked               int    `json:"parked"`
}

func (s *Scheduler) Preview(update policy.Update) (Preview, error) {
	if err := update.Config.Validate(); err != nil {
		return Preview{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUpdate(update); err != nil {
		return Preview{}, err
	}
	cfg := update.Config
	preview := Preview{
		BasedOn: s.revision, Predicted: s.revision + 1, Changes: policy.Differences(s.cfg, cfg),
		Node:             capacities(s.running, s.waiting, cfg.Parallel, cfg.Queued),
		Tenants:          make([]TenantPreview, 0, len(cfg.Tenants)),
		Retirements:      make([]Retirement, 0),
		ExpiringReceipts: max(0, s.terminal.Len()-cfg.Retained),
	}
	// Every currently active name missing from the target document will have
	// its generation retired rather than rejected, even with work in flight.
	for _, name := range s.names {
		g := s.gens[s.current[name]]
		if _, stays := cfg.Tenants[name]; !stays && g != nil {
			preview.Retirements = append(preview.Retirements, Retirement{
				Tenant: name, Generation: g.ID, Waiting: g.t.waiting, Running: g.t.running,
			})
		}
	}
	sort.Slice(preview.Retirements, func(i, j int) bool {
		return preview.Retirements[i].Generation < preview.Retirements[j].Generation
	})
	for _, name := range cfg.Names() {
		gid, exists := s.current[name]
		var state *tenant
		var generation uint64
		if exists {
			g := s.gens[gid]
			state = g.t
			generation = g.ID
		} else {
			// The target document introduces a brand-new generation; preview
			// its empty state with a throwaway tenant without mutating the
			// scheduler or consuming a generation id.
			state = newTenant(s.floor)
		}
		limits := cfg.Tenants[name]
		row := TenantPreview{
			Name: name, Generation: generation,
			LimitsPreview: capacities(state.running, state.waiting, limits.Active, limits.Queued),
			Lanes:         make([]LanePreview, 0, len(policy.Classes())),
		}
		for _, class := range policy.Classes() {
			lane := state.lanes[class]
			quota := cfg.Lane(name, class)
			next := LanePreview{
				Class: class, LimitsPreview: capacities(lane.running, lane.waiting.Len(), quota.Active, quota.Queued),
				EligibleWhenSlotFree: quota.Active > 0 && limits.Active > 0,
			}
			if head := lane.waiting.Front(); head != nil {
				job := head.Value.(*entry).job
				next.HeadSerial = job.Serial
				next.HeadAcceptedRevision = job.AcceptedRevision
			}
			if !next.EligibleWhenSlotFree {
				next.Parked = next.Queued
			}
			row.Lanes = append(row.Lanes, next)
		}
		preview.Tenants = append(preview.Tenants, row)
	}
	return preview, nil
}

func capacities(active, waiting, activeLimit, queueLimit int) LimitsPreview {
	return LimitsPreview{
		Active: active, Queued: waiting, ActiveLimit: activeLimit, QueueLimit: queueLimit,
		ActiveOverage: max(0, active-activeLimit), QueueOverage: max(0, waiting-queueLimit),
		AdmissionBlocked: waiting >= queueLimit,
	}
}

func (s *Scheduler) checkUpdate(update policy.Update) error {
	if s.draining {
		return &Failure{Code: "draining", Detail: "the node is closing"}
	}
	if update.Expected != s.revision {
		return &Failure{Code: "stale_revision", Detail: "configuration changed", Revision: s.revision}
	}
	// Removing a tenant with outstanding work is supported: its current
	// generation is retired and keeps draining while the name can be
	// re-added as a fresh generation in a subsequent replacement.
	return nil
}
