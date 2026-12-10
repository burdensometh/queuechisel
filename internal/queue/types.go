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

// Scope binds a work connection to one incarnation (generation) of a tenant
// name. A tenant name can be removed while its old generation still drains
// and then re-added as a brand-new generation; scopes keep the two namespaces
// and their capacity accounting apart.
type Scope struct {
	Tenant     string `json:"tenant"`
	Generation uint64 `json:"generation"`
}

type Artifact struct {
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Job struct {
	Key
	Generation       uint64        `json:"generation,omitempty"`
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
}

type Receipt struct {
	Job       Job  `json:"job"`
	Duplicate bool `json:"duplicate"`
}

type Lease struct {
	Key        Key
	Generation uint64
	Serial     uint64
	Worker     int
	Spec       work.Spec
	Revision   uint64
	Context    context.Context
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
	Name       string        `json:"name"`
	Generation uint64        `json:"generation,omitempty"`
	Retired    bool          `json:"retired,omitempty"`
	QoS        policy.Tenant `json:"qos"`
	Queued     int           `json:"queued"`
	Active     int           `json:"active"`
	Charged    int64         `json:"virtual_service"`
	Lanes      []LaneView    `json:"lanes"`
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
	Retired  []TenantView `json:"retired_tenants,omitempty"`
	Active   []Job        `json:"active"`
}

type Page struct {
	Jobs     []Job  `json:"jobs"`
	Next     uint64 `json:"next"`
	More     bool   `json:"more"`
	Revision uint64 `json:"revision"`
}
