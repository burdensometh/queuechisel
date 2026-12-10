package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

// batchPlanFile is the on-disk description of one atomic group. It may name
// the tenant; the -tenant flag overrides it and the default is studio.
type batchPlanFile struct {
	Tenant string           `json:"tenant"`
	Jobs   []batchPlanEntry `json:"jobs"`
}

type batchPlanEntry struct {
	ID   string    `json:"id"`
	Work work.Spec `json:"work"`
}

type batchWaitReport struct {
	Batch wire.BatchReply `json:"batch"`
	Jobs  []queue.Job     `json:"jobs"`
}

func batchWork(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("batch", errOut)
	host := f.String("tcp", "127.0.0.1:7417", "node work listener")
	tenantFlag := f.String("tenant", "", "bound tenant (overrides the plan file)")
	path := f.String("plan", "", "JSON group file: {\"tenant\":\"studio\",\"jobs\":[{\"id\":...,\"work\":{...}}]}")
	wait := f.Bool("wait", false, "wait for every admitted receipt to reach a terminal state")
	timeout := f.Duration("timeout", 60*time.Second, "total time for connect and optional waiting")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *path == "" {
		return errors.New("batch needs -plan PATH")
	}
	plan, err := readBatchPlan(*path)
	if err != nil {
		return err
	}
	tenant := *tenantFlag
	if tenant == "" {
		tenant = plan.Tenant
	}
	if tenant == "" {
		tenant = "studio"
	}
	if !policy.ValidTenant(tenant) {
		return errors.New("invalid tenant")
	}
	if len(plan.Jobs) == 0 {
		return errors.New("group plan must contain at least one job")
	}
	items := make([]queue.BatchItem, 0, len(plan.Jobs))
	for i, entry := range plan.Jobs {
		if !policy.ValidJob(entry.ID) {
			return fmt.Errorf("job %d has an invalid id", i+1)
		}
		if err := entry.Work.Validate(); err != nil {
			return fmt.Errorf("job %d (%s): %w", i+1, entry.ID, err)
		}
		items = append(items, queue.BatchItem{ID: entry.ID, Work: entry.Work})
	}

	runCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	client, err := wire.OpenClient(runCtx, *host, tenant, 2*time.Second)
	if err != nil {
		return err
	}
	defer client.Close()

	reply, err := client.SubmitBatch(runCtx, items)
	if err != nil {
		return err
	}
	if !*wait {
		return json.NewEncoder(out).Encode(reply)
	}

	jobs := make([]queue.Job, 0, len(reply.Receipts))
	for _, receipt := range reply.Receipts {
		job, waitErr := waitForBatchJob(runCtx, client, receipt.ID)
		if waitErr != nil {
			return errors.Join(waitErr, json.NewEncoder(out).Encode(batchWaitReport{Batch: reply, Jobs: jobs}))
		}
		jobs = append(jobs, job)
	}
	return json.NewEncoder(out).Encode(batchWaitReport{Batch: reply, Jobs: jobs})
}

func readBatchPlan(path string) (batchPlanFile, error) {
	file, err := os.Open(path)
	if err != nil {
		return batchPlanFile{}, err
	}
	defer file.Close()
	var plan batchPlanFile
	if err := policy.Decode(file, &plan); err != nil {
		return batchPlanFile{}, err
	}
	return plan, nil
}

func waitForBatchJob(ctx context.Context, client *wire.Client, id string) (queue.Job, error) {
	for ctx.Err() == nil {
		job, err := client.Await(ctx, id, 1500*time.Millisecond)
		if err == nil {
			return job, nil
		}
		var remote *wire.RemoteError
		if errors.As(err, &remote) && remote.Fault.Code == "wait_expired" {
			continue
		}
		return queue.Job{}, err
	}
	return queue.Job{}, ctx.Err()
}
