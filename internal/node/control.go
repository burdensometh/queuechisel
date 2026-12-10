package node

import (
	"time"

	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
)

func (n *Node) Policy() policy.Revision {
	return n.queue.Revision()
}

func (n *Node) Preview(update policy.Update) (queue.Preview, error) {
	return n.queue.Preview(update)
}

func (n *Node) Replace(update policy.Update) (wire.Updated, error) {
	revision, changes, evicted, err := n.queue.Update(update)
	if err != nil {
		return wire.Updated{}, err
	}
	retirements := n.queue.TakeRetirements()
	n.cleanup(evicted)
	return wire.Updated{Current: revision, Changes: changes, Retirements: retirements}, nil
}

func (n *Node) Activity() queue.Snapshot {
	return n.queue.Snapshot()
}

func (n *Node) Metrics(seconds int, sessions bool) wire.Metrics {
	backlog := n.queue.Snapshot()
	return wire.Metrics{
		Queue:     backlog,
		Ledger:    n.ledger.Snapshot(time.Now(), seconds, sessions),
		Artifacts: n.store.Usage(),
	}
}

func (n *Node) Process() observe.Process {
	return observe.Sample(n.instance)
}

func (n *Node) Events(after uint64, limit int, tenant string) observe.Events {
	return n.ledger.Events(after, limit, tenant)
}

var _ wire.AdminAPI = (*Node)(nil)
var _ wire.JobAPI = (*Node)(nil)
