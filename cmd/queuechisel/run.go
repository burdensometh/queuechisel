package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

type workResult struct {
	Session   uint64               `json:"session"`
	Duplicate bool                 `json:"duplicate"`
	Job       queue.Job            `json:"job"`
	Artifact  *artifact.Inspection `json:"verified_artifact,omitempty"`
}

func runWork(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("run", errOut)
	host := f.String("tcp", "127.0.0.1:7417", "node TCP endpoint")
	api := f.String("http", "http://127.0.0.1:7418", "node operations endpoint")
	tenant := f.String("tenant", "studio", "configured tenant")
	class := f.String("class", "interactive", "work class")
	id := f.String("id", "", "stable client job ID")
	units := f.Int("units", 1, "number of work units")
	effort := f.Int("effort", 256, "CPU rounds or file block size")
	seed := f.Uint64("seed", 0, "deterministic work seed")
	timeout := f.Duration("timeout", 30*time.Second, "total time to wait")
	verify := f.Bool("verify", true, "check the published artifact")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !policy.ValidJob(*id) || *timeout <= 0 {
		return errors.New("run needs a valid -id and positive timeout")
	}
	spec := work.Spec{Class: policy.Class(*class), Units: *units, Effort: *effort, Seed: *seed}
	if err := spec.Validate(); err != nil {
		return err
	}
	waiting, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	client, err := wire.OpenClient(waiting, *host, *tenant, 2*time.Second)
	if err != nil {
		return err
	}
	defer client.Close()
	operator, err := checkedOperator(waiting, *api, client.Hello(), *verify)
	if err != nil {
		return err
	}
	if operator != nil {
		defer operator.Close()
	}
	receipt, err := client.Submit(waiting, *id, spec)
	if err != nil {
		return err
	}
	job, err := terminal(waiting, client, receipt.Job)
	if err != nil {
		return err
	}
	result := workResult{Session: client.Hello().Session, Duplicate: receipt.Duplicate, Job: job}
	if job.State != queue.Succeeded {
		return errors.Join(json.NewEncoder(out).Encode(result), fmt.Errorf("job ended in state %s", job.State))
	}
	if operator != nil {
		inspection, err := operator.VerifyArtifact(waiting, job)
		if err != nil {
			return err
		}
		result.Artifact = &inspection
	}
	return json.NewEncoder(out).Encode(result)
}

func checkedOperator(ctx context.Context, address string, hello wire.Hello, enabled bool) (*wire.Operator, error) {
	if !enabled {
		return nil, nil
	}
	operator, err := wire.NewOperator(address, 5*time.Second)
	if err != nil {
		return nil, err
	}
	health, err := operator.Health(ctx)
	if err != nil {
		operator.Close()
		return nil, err
	}
	if !health.Ready || health.Instance != hello.Instance || health.PID != hello.PID {
		operator.Close()
		return nil, errors.New("work and operations addresses have different node identities")
	}
	return operator, nil
}

func terminal(ctx context.Context, client *wire.Client, job queue.Job) (queue.Job, error) {
	if job.State.Terminal() {
		return job, nil
	}
	for ctx.Err() == nil {
		finished, err := client.Await(ctx, job.ID, 750*time.Millisecond)
		if err == nil {
			if finished.Serial != job.Serial {
				return queue.Job{}, errors.New("job identifier was reused after receipt expiration")
			}
			return finished, nil
		}
		var remote *wire.RemoteError
		if !errors.As(err, &remote) || remote.Fault.Code != "wait_expired" {
			return queue.Job{}, err
		}
	}
	return queue.Job{}, ctx.Err()
}
