package node

import (
	"context"
	"errors"
	"os"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

func (n *Node) Submit(key queue.Key, spec work.Spec) (queue.Receipt, error) {
	return n.queue.Submit(key, spec)
}

func (n *Node) Job(key queue.Key) (queue.Job, error) {
	return n.queue.Job(key)
}

func (n *Node) Cancel(key queue.Key) (queue.Job, error) {
	update, err := n.queue.Cancel(key)
	if err != nil {
		return queue.Job{}, err
	}
	n.cleanup(update.Evicted)
	return update.Job, nil
}

func (n *Node) Await(ctx context.Context, key queue.Key) (queue.Job, error) {
	return n.queue.Await(ctx, key)
}

func (n *Node) List(tenant string, class policy.Class, state queue.State, after uint64, limit int) queue.Page {
	return n.queue.List(tenant, class, state, after, limit)
}

func (n *Node) OpenArtifact(key queue.Key) (*os.File, artifact.Recorded, error) {
	job, err := n.queue.Job(key)
	if err != nil {
		return nil, artifact.Recorded{}, err
	}
	if job.Artifact == nil || job.State != queue.Succeeded {
		if job.State.Terminal() {
			return nil, artifact.Recorded{}, artifact.ErrMissing
		}
		return nil, artifact.Recorded{}, &queue.Failure{Code: "not_complete", Detail: "job has not produced an artifact"}
	}
	return n.store.Open(job.Serial)
}

func (n *Node) worker(id int) {
	defer n.workers.Done()
	for {
		if n.attemptGate != nil {
			n.attemptGate()
		}
		lease, ok := n.queue.Take(n.ctx, id)
		if !ok {
			return
		}
		n.execute(lease)
	}
}

func (n *Node) execute(lease queue.Lease) {
	stage, err := n.store.Begin(lease.Serial, lease.Spec)
	if err != nil {
		n.finish(lease, err, nil)
		return
	}
	aborted := false
	abortStage := func() {
		if aborted {
			return
		}
		aborted = true
		if err := stage.Abort(); err != nil {
			n.artifactEvent(lease.Key, lease.Serial, "artifact_discard_failed", err)
		}
	}
	defer abortStage()
	runErr := n.engine.Run(lease.Context, lease.Spec, stage, func(progress work.Progress) {
		n.queue.Progress(lease, progress)
	})
	if runErr != nil && errors.Is(runErr, work.ErrTransientInput) {
		// The partial staging must never become a result and the serial must
		// be free before the scheduler hands the job out for another attempt.
		abortStage()
		n.finish(lease, publicError(runErr), nil)
		return
	}
	if runErr == nil {
		runErr = stage.Seal()
	}
	n.finish(lease, runErr, func() (queue.Artifact, error) {
		record, err := stage.Publish()
		return queue.Artifact{Size: record.Size, SHA256: record.SHA256}, err
	})
}

func (n *Node) finish(lease queue.Lease, runErr error, publish queue.Publish) {
	transition, err := n.queue.Finish(lease, publicError(runErr), publish)
	if err != nil {
		n.artifactEvent(lease.Key, lease.Serial, "stale_finish", err)
		return
	}
	n.cleanup(transition.Evicted)
}

func publicError(err error) error {
	if err == nil || errors.Is(err, artifact.ErrCapacity) {
		return err
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return errors.New(pathErr.Op + ": " + pathErr.Err.Error())
	}
	return err
}

func (n *Node) artifactEvent(key queue.Key, serial uint64, kind string, err error) {
	n.ledger.Event(observe.Event{
		Time: time.Now(), Kind: kind, Tenant: key.Tenant, JobID: key.ID,
		Serial: serial, Message: publicError(err).Error(),
	})
}

func (n *Node) cleanup(jobs []queue.Job) {
	for _, job := range jobs {
		if err := n.store.Drop(job.Serial); err != nil {
			n.artifactEvent(job.Key, job.Serial, "artifact_remove_failed", err)
		}
	}
}
