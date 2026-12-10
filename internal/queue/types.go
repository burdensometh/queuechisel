package queue

import (
	"context"
	"fmt"
	"queuechisel/internal/policy"
	"queuechisel/internal/work"
	"time"
)

type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	Canceling State = "canceling"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Canceled  State = "canceled"
)

func (s State) Terminal() bool {
	return s == Succeeded || s == Failed || s == Canceled
}

type Key struct {
	Tenant string `json:"tenant"`
	ID     string `json:"id"`
}

type Artifact struct {
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Job struct {
	Key
	Serial           uint64        `json:"serial"`
	Spec             work.Spec     `json:"spec"`
	State            State         `json:"state"`
	AcceptedRevision uint64        `json:"accepted_revision"`
	LeaseRevision    uint64        `json:"lease_revision,omitempty"`
	Charge           int64         `json:"charge,omitempty"`
	Worker           int           `json:"worker,omitempty"`
	Accepted         time.Time     `json:"accepted"`
	Started          *time.Time    `json:"started,omitempty"`
	Ended            *time.Time    `json:"ended,omitempty"`
	Progress         work.Progress `json:"progress"`
	Artifact         *Artifact     `json:"artifact,omitempty"`
	Settlement       *Settlement   `json:"settlement,omitempty"`
	Error            string        `json:"error,omitempty"`
}

// Settlement is the one-time re-pricing of a canceled running lease against
// the work actually completed when its execution returned. The tenant and
// class shares are re-priced with the weights frozen at grant; the recorded
// refunds are the difference between the whole-item grant increments and
// the measured-work increments in the scheduler's scaled virtual-service
// domain.
type Settlement struct {
	EstimatedCost int64  `json:"estimated_cost"`
	CompletedWork uint64 `json:"completed_work"`
	TotalWork     uint64 `json:"total_work"`
	TenantWeight  int    `json:"tenant_weight"`
	LaneWeight    int    `json:"lane_weight"`
	TenantCharge  int64  `json:"tenant_charge"`
	LaneCharge    int64  `json:"lane_charge"`
	TenantRefund  int64  `json:"tenant_refund"`
	LaneRefund    int64  `json:"lane_refund"`
}

type Receipt struct {
	Job       Job  `json:"job"`
	Duplicate bool `json:"duplicate"`
}

type Lease struct {
	Key      Key
	Serial   uint64
	Worker   int
	Spec     work.Spec
	Revision uint64
	Context  context.Context
}

type Transition struct {
	Job     Job
	Evicted []Job
	Changed bool
}

type Failure struct {
	Code     string
	Detail   string
	Revision uint64
}

func (f *Failure) Error() string {
	if f.Revision != 0 {
		return fmt.Sprintf("%s: %s (revision %d)", f.Code, f.Detail, f.Revision)
	}
	return f.Code + ": " + f.Detail
}

type LaneView struct {
	Class   policy.Class `json:"class"`
	QoS     policy.Lane  `json:"qos"`
	Queued  int          `json:"queued"`
	Active  int          `json:"active"`
	Charged int64        `json:"virtual_service"`
	Head    *Job         `json:"head,omitempty"`
	Blocked string       `json:"blocked,omitempty"`
}

type TenantView struct {
	Name    string        `json:"name"`
	QoS     policy.Tenant `json:"qos"`
	Queued  int           `json:"queued"`
	Active  int           `json:"active"`
	Charged int64         `json:"virtual_service"`
	Lanes   []LaneView    `json:"lanes"`
}

type Snapshot struct {
	Revision uint64       `json:"revision"`
	Draining bool         `json:"draining"`
	Parallel int          `json:"parallel"`
	Queued   int          `json:"queued"`
	Running  int          `json:"running"`
	Retained int          `json:"retained"`
	AsOf     time.Time    `json:"as_of"`
	Tenants  []TenantView `json:"tenants"`
	Active   []Job        `json:"active"`
}

type Page struct {
	Jobs     []Job  `json:"jobs"`
	Next     uint64 `json:"next"`
	More     bool   `json:"more"`
	Revision uint64 `json:"revision"`
}
