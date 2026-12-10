package main

import (
	"context"
	"errors"
	"io"
	"time"

	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
)

// drainNode triggers an online deadline-bounded drain on a running node. With
// -wait=true (the default) it follows the drain to completion and waits for
// the node process to close, printing the final drain status.
func drainNode(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("drain", errOut)
	apiAddress := f.String("http", "http://127.0.0.1:7418", "node operations endpoint")
	deadline := f.Duration("deadline", queue.DefaultDrainDeadline, "maximum time existing leases may run before cancellation")
	linger := f.Duration("linger", queue.DefaultDrainLinger, "observation window after settlement before the node closes")
	wait := f.Bool("wait", true, "wait for drain completion and node exit")
	timeout := f.Duration("timeout", 60*time.Second, "overall time to wait for the drain and node close")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("drain expects flags only")
	}
	if *deadline < queue.MinDrainDeadline || *deadline > queue.MaxDrainDeadline {
		return errors.New("deadline must be between 1ms and 10m")
	}
	if *linger < 0 || *linger > queue.MaxDrainLinger {
		return errors.New("linger must be between 0 and 30s")
	}
	operator, err := wire.NewOperator(*apiAddress, 5*time.Second)
	if err != nil {
		return err
	}
	defer operator.Close()

	waitCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	status, err := operator.StartDrain(waitCtx, *deadline, *linger)
	if err != nil {
		return err
	}
	if !*wait {
		return pretty(out, status.DrainInfo)
	}

	final, err := waitDrainComplete(waitCtx, operator, status)
	if err != nil {
		return err
	}
	if err := waitNodeClosed(waitCtx, operator); err != nil {
		return err
	}
	return pretty(out, final)
}

func waitDrainComplete(ctx context.Context, op *wire.Operator, initial wire.DrainStatus) (queue.DrainInfo, error) {
	last := initial.DrainInfo
	if last.Phase == queue.DrainComplete {
		return last, nil
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return queue.DrainInfo{}, ctx.Err()
		case <-ticker.C:
		}
		current, err := op.DrainStatus(ctx)
		if err != nil {
			var remote *wire.RemoteError
			if errors.As(err, &remote) {
				continue
			}
			// The node may have closed before the complete phase was polled
			// (e.g. a zero linger); the armed drain already succeeded.
			return last, nil
		}
		last = current.DrainInfo
		if current.Phase == queue.DrainComplete {
			return last, nil
		}
	}
}

func waitNodeClosed(ctx context.Context, op *wire.Operator) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := op.Health(ctx)
		if err != nil {
			var remote *wire.RemoteError
			if errors.As(err, &remote) {
				continue
			}
			// Connection refused, EOF or a non-2xx readiness response means
			// the node has begun or finished closing.
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
