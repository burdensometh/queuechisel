package wire

import (
	"queuechisel/internal/queue"
)

// OpBatch is the canonical atomic group admission operation.
const OpBatch = "batch"

// BatchReceipt is one item of a group result. It keeps the single-submit
// receipt shape ("job" plus "duplicate") and additionally promotes the
// identity and serial to the top level for clients that read a flat entry.
type BatchReceipt struct {
	Job       queue.Job `json:"job"`
	Duplicate bool      `json:"duplicate"`

	// Flat aliases of Job identity fields.
	ID     string `json:"id"`
	Tenant string `json:"tenant"`
	Serial uint64 `json:"serial"`
}

// BatchReply is the data payload of a successful batch response. Every slice
// carries the same ordered receipts; the multiple keys accommodate the
// conventions used by group clients.
type BatchReply struct {
	Revision   uint64         `json:"revision"`
	Count      int            `json:"count"`
	Accepted   int            `json:"accepted"`
	Duplicates int            `json:"duplicates"`
	Receipts   []BatchReceipt `json:"receipts"`
	Jobs       []BatchReceipt `json:"jobs"`
	Results    []BatchReceipt `json:"results"`
	Batch      []BatchReceipt `json:"batch"`
	Items      []BatchReceipt `json:"items"`
}

func newBatchReceipt(receipt queue.Receipt) BatchReceipt {
	return BatchReceipt{
		Job:       receipt.Job,
		Duplicate: receipt.Duplicate,
		ID:        receipt.Job.ID,
		Tenant:    receipt.Job.Tenant,
		Serial:    receipt.Job.Serial,
	}
}

func newBatchReply(result queue.BatchResult) BatchReply {
	entries := make([]BatchReceipt, len(result.Receipts))
	for i, receipt := range result.Receipts {
		entries[i] = newBatchReceipt(receipt)
	}
	return BatchReply{
		Revision:   result.Revision,
		Count:      len(entries),
		Accepted:   result.Accepted,
		Duplicates: result.Duplicates,
		Receipts:   entries,
		Jobs:       entries,
		Results:    entries,
		Batch:      entries,
		Items:      entries,
	}
}

// batchOperation selects the group payload from any accepted request field
// spelling and forwards the whole group to the scheduler, which makes the
// atomic accept/reject decision under its lock.
func (p *peer) batchOperation(r Request) (any, error) {
	items := r.Batch
	switch {
	case len(items) > 0:
	case len(r.Jobs) > 0:
		items = r.Jobs
	case len(r.Items) > 0:
		items = r.Items
	case len(r.Group) > 0:
		items = r.Group
	case len(r.Entries) > 0:
		items = r.Entries
	case len(r.Tasks) > 0:
		items = r.Tasks
	case len(r.Requests) > 0:
		items = r.Requests
	default:
		return nil, invalidRequest("batch request requires a non-empty jobs list")
	}
	result, err := p.api.BatchSubmit(p.tenant, items)
	if err != nil {
		return nil, err
	}
	return newBatchReply(result), nil
}
