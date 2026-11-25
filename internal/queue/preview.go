package queue

import (
	"queuechisel/internal/policy"
)

type Preview struct {
	BasedOn          uint64          `json:"based_on"`
	Predicted        uint64          `json:"predicted"`
	Changes          []policy.Change `json:"changes"`
	Node             LimitsPreview   `json:"node"`
	Tenants          []TenantPreview `json:"tenants"`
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
	Name string `json:"name"`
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
		ExpiringReceipts: max(0, s.terminal.Len()-cfg.Retained),
	}
	for _, name := range cfg.Names() {
		current := s.tenants[name]
		if current == nil {
			current = newTenant(s.floor)
		}
		limits := cfg.Tenants[name]
		row := TenantPreview{
			Name: name, LimitsPreview: capacities(current.running, current.waiting, limits.Active, limits.Queued),
			Lanes: make([]LanePreview, 0, len(policy.Classes())),
		}
		for _, class := range policy.Classes() {
			lane := current.lanes[class]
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
	for _, name := range s.names {
		state := s.tenants[name]
		if _, present := update.Config.Tenants[name]; !present && (state.waiting != 0 || state.running != 0) {
			return &Failure{Code: "tenant_busy", Detail: "tenant " + name + " still has jobs", Revision: s.revision}
		}
	}
	return nil
}
