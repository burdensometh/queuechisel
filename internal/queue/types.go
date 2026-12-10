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
	Error            string        `json:"error,omitempty"`
	Reason           string        `json:"reason,omitempty"`
}

// Drain reasons give a machine-readable explanation for jobs terminalized by
// a deadline-bounded drain.
const (
	DrainReasonQueued   = "drain_queued"
	DrainReasonDeadline = "drain_deadline"
)

// DrainPhase is the lifecycle phase of an online drain.
type DrainPhase string

const (
	// DrainGrace accepts completion of leases already granted; new work is
	// rejected and queued jobs were terminalized at drain entry.
	DrainGrace DrainPhase = "grace"
	// DrainFinalizing means the deadline elapsed and outstanding leases were
	// canceled; their workers are settling.
	DrainFinalizing DrainPhase = "finalizing"
	// DrainComplete means every job is terminal and every worker has returned;
	// the node is about to close its listeners.
	DrainComplete DrainPhase = "complete"
)

// DrainOptions parameterizes an online drain.
type DrainOptions struct {
	Deadline time.Time
	Linger   time.Duration
}

// DrainInfo is the observable state of a drain.
type DrainInfo struct {
	Draining       bool       `json:"draining"`
	Phase          DrainPhase `json:"phase"`
	StartedAt      time.Time  `json:"started_at"`
	Deadline       time.Time  `json:"deadline"`
	DeadlineMS     int64      `json:"deadline_ms"`
	LingerMS       int64      `json:"linger_ms,omitempty"`
	QueuedCanceled int        `json:"queued_canceled"`
	ForcedCanceled int        `json:"forced_canceled"`
	Active         int        `json:"active"`
	Queued         int        `json:"queued"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
	Reason         string     `json:"reason,omitempty"`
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
	Drain    *DrainInfo   `json:"drain,omitempty"`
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
