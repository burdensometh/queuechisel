package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

type Node struct {
	instance string
	pid      int
	store    *artifact.Store
	queue    *queue.Scheduler
	ledger   *observe.Ledger
	engine   work.Executor
	tcp      *wire.TCP
	listener net.Listener
	http     *http.Server
	workers  sync.WaitGroup
	serve    sync.WaitGroup
	done     chan struct{}
	failures chan error
	ready    atomic.Bool
	stopOnce sync.Once
	stopErr  error
	ctx      context.Context
	cancel   context.CancelFunc

	drainMu sync.Mutex
	drain   *drainRun
}

// drainRun tracks one armed deadline drain and its orchestration goroutine.
type drainRun struct {
	done chan struct{}
}

type Startup struct {
	Instance  string `json:"instance"`
	PID       int    `json:"pid"`
	TCP       string `json:"tcp"`
	HTTP      string `json:"http"`
	Directory string `json:"directory"`
}

func Start(cfg Config) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	tcp, err := net.Listen("tcp", cfg.TCP)
	if err != nil {
		return nil, fmt.Errorf("listen for work: %w", err)
	}
	httpListener, err := net.Listen("tcp", cfg.HTTP)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("listen for operations: %w", err), tcp.Close())
	}
	store, err := artifact.New(cfg.Data, cfg.Quota)
	if err != nil {
		return nil, errors.Join(err, tcp.Close(), httpListener.Close())
	}
	ledger := observe.New(time.Now(), cfg.Events)
	scheduler, err := queue.New(cfg.Policy, time.Now, ledger.Job)
	if err != nil {
		return nil, errors.Join(err, tcp.Close(), httpListener.Close(), store.Close())
	}
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, errors.Join(err, tcp.Close(), httpListener.Close(), store.Close())
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		instance: hex.EncodeToString(id[:]), pid: os.Getpid(), ctx: ctx, cancel: cancel,
		listener: wire.BoundOperations(httpListener, 32), store: store, queue: scheduler, ledger: ledger, engine: work.New(store.Input()),
		done: make(chan struct{}), failures: make(chan error, 2),
	}
	n.tcp = wire.NewTCP(tcp, n, ledger, wire.Settings{Sessions: cfg.Sessions, Idle: cfg.Idle, Write: cfg.Write})
	n.http = &http.Server{
		Handler: wire.Admin(n), ReadTimeout: 5 * time.Second, ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	n.launch()
	return n, nil
}

func (n *Node) launch() {
	n.ready.Store(true)
	n.serve.Add(2)
	go func() {
		defer n.serve.Done()
		if err := n.tcp.Serve(); err != nil {
			n.failures <- fmt.Errorf("work listener: %w", err)
		}
	}()
	go func() {
		defer n.serve.Done()
		if err := n.http.Serve(n.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			n.failures <- fmt.Errorf("operations listener: %w", err)
		}
	}()
	for i := 1; i <= policy.MaxWorkers; i++ {
		n.workers.Add(1)
		go n.worker(i)
	}
	n.ledger.Event(observe.Event{Kind: "ready", Time: time.Now(), Version: 1})
}

func (n *Node) Startup() Startup {
	return Startup{
		Instance: n.instance, PID: n.pid, TCP: n.tcp.Address(),
		HTTP: "http://" + n.listener.Addr().String(), Directory: n.store.Directory(),
	}
}

func (n *Node) Errors() <-chan error {
	return n.failures
}

func (n *Node) Close(ctx context.Context) error {
	n.stopOnce.Do(func() { go n.shutdown() })
	select {
	case <-n.done:
		return n.stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done is closed once the node has fully shut down.
func (n *Node) Done() <-chan struct{} {
	return n.done
}

func (n *Node) shutdown() {
	defer close(n.done)
	n.ready.Store(false)
	n.tcp.Stop()
	for _, transition := range n.queue.Drain() {
		n.cleanup(transition.Evicted)
	}
	n.cancel()
	n.workers.Wait()
	n.tcp.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	httpErr := n.http.Shutdown(ctx)
	if httpErr != nil {
		httpErr = errors.Join(httpErr, n.http.Close())
	}
	n.serve.Wait()
	n.stopErr = errors.Join(httpErr, n.store.Close())
	close(n.failures)
}

func (n *Node) Health() wire.Health {
	health := wire.Health{Instance: n.instance, PID: n.pid, Ready: n.ready.Load(), Revision: n.queue.Version()}
	if info, ok := n.queue.DrainStatus(); ok {
		health.Drain = &info
	}
	return health
}

func (n *Node) Hello(id uint64, tenant string) (wire.Hello, error) {
	revision, ok := n.queue.SessionRevision(tenant)
	if !ok {
		if n.queue.Draining() {
			return wire.Hello{}, &queue.Failure{Code: "draining", Detail: "node is draining; no new work sessions are accepted"}
		}
		return wire.Hello{}, &queue.Failure{Code: "unknown_tenant", Detail: "tenant cannot open a work session"}
	}
	return wire.Hello{Session: id, Tenant: tenant, Instance: n.instance, PID: n.pid, Revision: revision}, nil
}

func (n *Node) Pong(id uint64) wire.Pong {
	return wire.Pong{Session: id, Revision: n.queue.Version(), ServerTime: time.Now()}
}
