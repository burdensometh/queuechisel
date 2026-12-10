package queue

import (
	"encoding/json"
	"fmt"

	"queuechisel/internal/policy"
	"queuechisel/internal/work"
)

// MaxBatchItems bounds the number of tasks in one atomic group admission.
// The work frame and JSON document limits apply before this bound.
const MaxBatchItems = 1024

// BatchItem is one task in a group submitted over a bound work connection.
// The tenant is the connection's bound tenant.
type BatchItem struct {
	ID   string    `json:"id"`
	Work work.Spec `json:"work"`
}

// UnmarshalJSON accepts both the canonical "work" descriptor and the
// equivalent "spec" spelling, so group requests from different clients
// can describe each task naturally. Unknown fields inside an item are
// ignored here because the item owns its own decoding.
func (b *BatchItem) UnmarshalJSON(data []byte) error {
	var raw struct {
		ID   string          `json:"id"`
		Work json.RawMessage `json:"work"`
		Spec json.RawMessage `json:"spec"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	b.ID = raw.ID
	descriptor := raw.Work
	if len(descriptor) == 0 {
		descriptor = raw.Spec
	}
	if len(descriptor) > 0 {
		if err := json.Unmarshal(descriptor, &b.Work); err != nil {
			return err
		}
	}
	return nil
}

// BatchEntry is the scheduler-level form of a batch item carrying its key.
// The wire connection always supplies one bound tenant; the key form lets
// the scheduler be exercised directly with explicit identities.
type BatchEntry struct {
	Key  Key       `json:"key"`
	Work work.Spec `json:"work"`
}

// BatchResult is the outcome of an atomic group admission. Receipts are in
// request order and each element is identical in shape to a single-submit
// Receipt. The Jobs/Results/Batch/Items fields alias the same ordered slice
// so callers and protocol variants can read the convention they expect.
type BatchResult struct {
	Revision   uint64    `json:"revision"`
	Receipts   []Receipt `json:"receipts"`
	Jobs       []Receipt `json:"jobs"`
	Results    []Receipt `json:"results,omitempty"`
	Batch      []Receipt `json:"batch,omitempty"`
	Items      []Receipt `json:"items,omitempty"`
	Accepted   int       `json:"accepted"`
	Duplicates int       `json:"duplicates"`
}

// SubmitBatch admits a whole group for one tenant as a single atomic
// decision. Every item is validated first; capacity is then checked against
// the live scheduler occupancy plus the new items already planned inside
// this group, all under the scheduler lock. If any new item cannot fit its
// node/tenant/class queue or any existing identifier carries different work,
// the call returns an error and no receipt, queue occupancy, serial or event
// is created.
//
// An identifier that already exists with the same specification is an
// idempotent replay: its original receipt (including its original serial) is
// returned with Duplicate set and the replay consumes no additional quota.
// This makes retrying an accepted group safe after a lost response.
func (s *Scheduler) SubmitBatch(tenant string, items []BatchItem) (BatchResult, error) {
	entries := make([]BatchEntry, len(items))
	for i := range items {
		entries[i] = BatchEntry{Key: Key{Tenant: tenant, ID: items[i].ID}, Work: items[i].Work}
	}
	return s.SubmitBatchEntries(entries)
}

// BatchSubmit is an alias for SubmitBatch using the common verb-first name.
func (s *Scheduler) BatchSubmit(tenant string, items []BatchItem) (BatchResult, error) {
	return s.SubmitBatch(tenant, items)
}

// SubmitGroup is an alias for SubmitBatch.
func (s *Scheduler) SubmitGroup(tenant string, items []BatchItem) (BatchResult, error) {
	return s.SubmitBatch(tenant, items)
}

// AdmitBatch is an alias for SubmitBatch.
func (s *Scheduler) AdmitBatch(tenant string, items []BatchItem) (BatchResult, error) {
	return s.SubmitBatch(tenant, items)
}

// AcceptBatch is an alias for SubmitBatch.
func (s *Scheduler) AcceptBatch(tenant string, items []BatchItem) (BatchResult, error) {
	return s.SubmitBatch(tenant, items)
}

// SubmitBatchReceipts runs the atomic group admission and returns just the
// ordered per-item receipts.
func (s *Scheduler) SubmitBatchReceipts(tenant string, items []BatchItem) ([]Receipt, error) {
	result, err := s.SubmitBatch(tenant, items)
	if err != nil {
		return nil, err
	}
	return result.Receipts, nil
}

// SubmitBatchEntries is the key-based entry point for atomic group admission.
// Entries may name different tenants; the work protocol only ever uses the
// connection's bound tenant.
func (s *Scheduler) SubmitBatchEntries(entries []BatchEntry) (BatchResult, error) {
	if len(entries) == 0 {
		return BatchResult{}, &Failure{Code: "invalid_request", Detail: "batch requires at least one job"}
	}
	if len(entries) > MaxBatchItems {
		return BatchResult{}, &Failure{
			Code: "invalid_request", Detail: fmt.Sprintf("batch exceeds the limit of %d jobs", MaxBatchItems),
		}
	}
	for i := range entries {
		entry := entries[i]
		if !policy.ValidTenant(entry.Key.Tenant) || !policy.ValidJob(entry.Key.ID) {
			return BatchResult{}, &Failure{Code: "invalid_job", Index: i, JobID: entry.Key.ID,
				Detail: "invalid tenant or job identifier"}
		}
		if err := entry.Work.Validate(); err != nil {
			return BatchResult{}, &Failure{Code: "invalid_work", Index: i, JobID: entry.Key.ID, Detail: err.Error()}
		}
	}

	// The entire decide-and-commit sequence runs under one lock acquisition,
	// so concurrent submissions and policy replacements are serialized with
	// this group: the quotas observed here are exactly those available when
	// the group is accepted.
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.draining {
		return BatchResult{}, &Failure{Code: "draining", Detail: "the node is closing", Revision: s.revision}
	}

	receipts := make([]Receipt, len(entries))
	planned := make([]int, 0, len(entries))
	seen := make(map[Key]int, len(entries))

	// Tentative occupancy contributed by the new items of this group that
	// passed their checks so far. Replays of existing jobs are already
	// counted in the live counters and add nothing here.
	addedNode := 0
	addedTenant := make(map[string]int)
	addedLane := make(map[string]map[policy.Class]int)

	for i := range entries {
		entry := entries[i]
		key := entry.Key

		if previous := s.records[key]; previous != nil {
			if previous.job.Spec != entry.Work {
				return BatchResult{}, &Failure{Code: "job_conflict", Index: i, JobID: key.ID,
					Detail: "job identifier has different work"}
			}
			// Idempotent retry: hand back the original receipt verbatim.
			receipts[i] = Receipt{Job: copyJob(previous.job), Duplicate: true}
			continue
		}

		if first, repeated := seen[key]; repeated {
			return BatchResult{}, &Failure{Code: "job_conflict", Index: i, JobID: key.ID,
				Detail: fmt.Sprintf("job identifier is repeated in the batch (first occurrence at position %d)", first)}
		}
		seen[key] = i

		tenantState := s.tenants[key.Tenant]
		if tenantState == nil {
			return BatchResult{}, &Failure{Code: "unknown_tenant", Index: i, JobID: key.ID,
				Detail: "tenant is not configured"}
		}
		class := entry.Work.Class
		laneState := tenantState.lanes[class]
		tenantName := key.Tenant

		// The predicates mirror admission() but include the group's own
		// tentative additions, so a group of k items sharing a queue is
		// judged against the slots remaining after its earlier items.
		if s.waiting+addedNode >= s.cfg.Queued {
			return BatchResult{}, batchCapacityFailure("node_queue_full", i, key.ID, "node queue limit reached")
		}
		if tenantState.waiting+addedTenant[tenantName] >= s.cfg.Tenants[tenantName].Queued {
			return BatchResult{}, batchCapacityFailure("tenant_queue_full", i, key.ID, "tenant queue limit reached")
		}
		if laneState.waiting.Len()+groupLaneAdded(addedLane, tenantName, class) >= s.cfg.Lane(tenantName, class).Queued {
			return BatchResult{}, batchCapacityFailure("lane_queue_full", i, key.ID, "work class queue limit reached")
		}

		addedNode++
		addedTenant[tenantName]++
		if addedLane[tenantName] == nil {
			addedLane[tenantName] = make(map[policy.Class]int)
		}
		addedLane[tenantName][class]++
		planned = append(planned, i)
	}

	// Commit phase: every item passed. Assign serials and enqueue the new
	// entries in request order. No error is possible from this point on.
	newCount := 0
	for _, i := range planned {
		plannedItem := entries[i]
		key := plannedItem.Key
		tenantState := s.tenants[key.Tenant]
		laneState := tenantState.lanes[plannedItem.Work.Class]

		s.serial++
		item := &entry{job: Job{
			Key:              key,
			Spec:             plannedItem.Work,
			Serial:           s.serial,
			State:            Queued,
			Accepted:         s.now(),
			AcceptedRevision: s.revision,
		}}
		s.enqueue(tenantState, laneState, item)
		s.records[key] = item
		s.emit("accepted", item.job.Accepted, item.job)
		receipts[i] = Receipt{Job: copyJob(item.job)}
		newCount++
	}

	if newCount > 0 {
		s.notify()
	}
	return BatchResult{
		Revision:   s.revision,
		Receipts:   receipts,
		Jobs:       receipts,
		Results:    receipts,
		Batch:      receipts,
		Items:      receipts,
		Accepted:   newCount,
		Duplicates: len(entries) - newCount,
	}, nil
}

func groupLaneAdded(added map[string]map[policy.Class]int, tenant string, class policy.Class) int {
	if lanes, ok := added[tenant]; ok {
		return lanes[class]
	}
	return 0
}

func batchCapacityFailure(code string, index int, id string, detail string) error {
	return &Failure{Code: code, Index: index, JobID: id, Detail: detail}
}
