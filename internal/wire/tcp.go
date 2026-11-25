package wire

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"
)

type Settings struct {
	Sessions int
	Idle     time.Duration
	Write    time.Duration
}

type TCP struct {
	api      JobAPI
	log      SessionLog
	cfg      Settings
	mu       sync.Mutex
	stopping bool
	listener net.Listener
	active   map[uint64]net.Conn
	next     uint64
	ctx      context.Context
	cancel   context.CancelFunc
	peers    sync.WaitGroup
	done     chan struct{}
}

func NewTCP(listener net.Listener, api JobAPI, log SessionLog, cfg Settings) *TCP {
	cfg.Sessions = min(max(cfg.Sessions, 1), MaxSessions)
	ctx, cancel := context.WithCancel(context.Background())
	return &TCP{
		listener: listener, api: api, log: log, cfg: cfg, ctx: ctx, cancel: cancel,
		active: make(map[uint64]net.Conn), done: make(chan struct{}),
	}
}

func (t *TCP) Address() string {
	return t.listener.Addr().String()
}

func (t *TCP) Serve() error {
	defer close(t.done)
	var wait time.Duration
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || t.ctx.Err() != nil {
				return nil
			}
			if temporary, ok := err.(interface{ Temporary() bool }); ok && temporary.Temporary() {
				wait = min(max(wait*2, 5*time.Millisecond), time.Second)
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-t.ctx.Done():
					timer.Stop()
					return nil
				}
				continue
			}
			return err
		}
		wait = 0
		if tcp, ok := conn.(*net.TCPConn); ok {
			tcp.SetKeepAlive(true)
			tcp.SetKeepAlivePeriod(30 * time.Second)
		}
		t.admit(conn)
	}
}

func (t *TCP) admit(conn net.Conn) {
	t.mu.Lock()
	if t.stopping {
		t.mu.Unlock()
		conn.Close()
		return
	}
	if len(t.active) == t.cfg.Sessions {
		t.mu.Unlock()
		t.log.Refuse(time.Now())
		send(conn, Response{Error: &Fault{Code: "connection_limit", Detail: "no session available"}}, min(t.cfg.Write, 200*time.Millisecond))
		conn.Close()
		return
	}
	t.next++
	id := t.next
	t.active[id] = conn
	t.peers.Add(1)
	t.mu.Unlock()
	t.log.Open(time.Now(), id)
	go t.servePeer(id, conn)
}

func (t *TCP) servePeer(id uint64, conn net.Conn) {
	defer t.peers.Done()
	peer := newPeer(id, conn, t.cfg, t.api, t.log)
	reason := peer.serve(t.ctx)
	conn.Close()
	t.mu.Lock()
	delete(t.active, id)
	t.mu.Unlock()
	t.log.Close(time.Now(), id, reason)
}

func (t *TCP) Stop() {
	t.mu.Lock()
	if t.stopping {
		t.mu.Unlock()
		return
	}
	t.stopping = true
	t.cancel()
	t.listener.Close()
	for _, conn := range t.active {
		conn.Close()
	}
	t.mu.Unlock()
}

func (t *TCP) Wait() {
	<-t.done
	t.peers.Wait()
}
