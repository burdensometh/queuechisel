package node

import (
	"context"
	"fmt"
	"time"

	"queuechisel/internal/observe"
	"queuechisel/internal/queue"
)

// Drain timing bounds mirror the queue package limits; callers resolve their
// own defaults (the HTTP layer defaults an absent linger to the safe
// observation window).
const (
	minDrainDeadline   = queue.MinDrainDeadline
	maxDrainDeadline   = queue.MaxDrainDeadline
	defaultDrainLinger = queue.DefaultDrainLinger
	maxDrainLinger     = queue.MaxDrainLinger
	drainSettleBudget  = 10 * time.Second
)

// StartDrain arms an online, deadline-bounded drain. It returns as soon as the
// drain phase has begun; deadline enforcement and the final node close run in
// a background orchestrator. A repeated call while a drain is active returns
// the current state without arming a second drain.
func (n *Node) StartDrain(options queue.DrainOptions) (queue.DrainInfo, error) {
	deadline := options.Deadline
	if deadline.IsZero() {
		deadline = time.Now().Add(queue.DefaultDrainDeadline)
	}
	if d := time.Until(deadline); d < minDrainDeadline || d > maxDrainDeadline {
		return queue.DrainInfo{}, &queue.Failure{
			Code: "invalid_request", Detail: "drain deadline must be between 1ms and 10m in the future",
		}
	}
	linger := options.Linger
	if linger < 0 || linger > maxDrainLinger {
		return queue.DrainInfo{}, &queue.Failure{
			Code: "invalid_request", Detail: "drain linger must be between 0 and 30s",
		}
	}

	n.drainMu.Lock()
	if n.drain != nil {
		n.drainMu.Unlock()
		info, _ := n.queue.DrainStatus()
		return info, nil
	}
	requestedMS := deadline.Sub(time.Now()).Milliseconds()
	info, transitions, err := n.queue.BeginDrain(deadline, requestedMS, linger)
	if err != nil {
		n.drainMu.Unlock()
		return queue.DrainInfo{}, err
	}
	run := &drainRun{done: make(chan struct{})}
	n.drain = run
	n.drainMu.Unlock()

	for _, transition := range transitions {
		n.cleanup(transition.Evicted)
	}
	n.ledger.Event(observe.Event{
		Kind:    "drain_started",
		Time:    time.Now(),
		Message: fmt.Sprintf("deadline=%s queued_canceled=%d", deadline.Format(time.RFC3339Nano), info.QueuedCanceled),
	})
	go n.runDrain(queue.DrainOptions{Deadline: deadline, Linger: linger}, run)
	return info, nil
}

// DrainStatus reports the active drain, if any.
func (n *Node) DrainStatus() (queue.DrainInfo, bool) {
	return n.queue.DrainStatus()
}

// runDrain drives the drain lifecycle: wait for granted leases to finish on
// their own, enforce the deadline by canceling stragglers, wait for every
// worker to return (which also removes staged artifacts), give old
// connections a short observation window, and only then close the node.
func (n *Node) runDrain(options queue.DrainOptions, run *drainRun) {
	defer close(run.done)

	deadline := options.Deadline
	timer := time.NewTimer(max(0, time.Until(deadline)))
	defer timer.Stop()

	idleDone := make(chan struct{})
	idleCtx, idleCancel := context.WithCancel(n.ctx)
	defer idleCancel()
	go func() {
		_ = n.queue.WaitIdle(idleCtx)
		close(idleDone)
	}()

	select {
	case <-idleDone:
		// Every granted lease settled before the deadline; no force needed.
	case <-timer.C:
		idleCancel()
		info := n.queue.ExpireDrain()
		n.ledger.Event(observe.Event{
			Kind:    "drain_deadline",
			Time:    time.Now(),
			Message: fmt.Sprintf("deadline reached; forced_canceled=%d", info.ForcedCanceled),
		})
		settleCtx, cancel := context.WithTimeout(n.ctx, drainSettleBudget)
		_ = n.queue.WaitIdle(settleCtx)
		cancel()
	case <-n.ctx.Done():
		// Process shutdown (e.g. SIGTERM) is tearing the node down; the
		// shutdown path performs the equivalent force-cancel and wait.
		return
	}

	// All lease executions have returned and their stage defers (including
	// partial-artifact removal) have run.
	n.workers.Wait()
	info := n.queue.CompleteDrain()
	n.ledger.Event(observe.Event{
		Kind:    "drain_complete",
		Time:    time.Now(),
		Message: fmt.Sprintf("phase=%s forced_canceled=%d", info.Phase, info.ForcedCanceled),
	})

	// Keep listeners and old connections alive briefly so clients can read
	// the terminal states (and fetch successful artifacts) before close.
	if options.Linger > 0 {
		select {
		case <-time.After(options.Linger):
		case <-n.ctx.Done():
		}
	}
	_ = n.Close(context.Background())
}
