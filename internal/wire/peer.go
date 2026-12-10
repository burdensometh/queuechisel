package wire

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
)

type peer struct {
	id     uint64
	tenant string
	conn   net.Conn
	in     *bufio.Reader
	cfg    Settings
	api    JobAPI
	log    SessionLog
}

func newPeer(id uint64, conn net.Conn, cfg Settings, api JobAPI, log SessionLog) *peer {
	return &peer{id: id, conn: conn, in: bufio.NewReaderSize(conn, MaxFrame), cfg: cfg, api: api, log: log}
}

func (p *peer) serve(ctx context.Context) string {
	for ctx.Err() == nil {
		if err := p.conn.SetReadDeadline(time.Now().Add(p.cfg.Idle)); err != nil {
			return "read_deadline"
		}
		data, input, err := readFrame(p.in)
		if err != nil {
			return p.readFailure(err, input)
		}
		start := time.Now()
		result := p.handle(ctx, data)
		n, err := send(p.conn, result, p.cfg.Write)
		p.log.Request(time.Now(), p.id, time.Since(start), input, n, !result.OK || err != nil)
		if err != nil {
			return "write_failed"
		}
	}
	return "node_stopping"
}

func (p *peer) readFailure(err error, input int) string {
	switch {
	case errors.Is(err, errFrameSize), errors.Is(err, errIncomplete):
		n, _ := send(p.conn, Response{Error: &Fault{Code: "invalid_frame", Detail: err.Error()}}, p.cfg.Write)
		p.log.Request(time.Now(), p.id, 0, input, n, true)
		return "invalid_frame"
	case errors.Is(err, io.EOF):
		return "peer_eof"
	case errors.Is(err, net.ErrClosed):
		return "node_stopping"
	default:
		var network net.Error
		if errors.As(err, &network) && network.Timeout() {
			return "idle_timeout"
		}
		return "read_failed"
	}
}

func (p *peer) handle(ctx context.Context, line []byte) Response {
	var request Request
	if err := policy.Decode(bytes.NewReader(line), &request); err != nil {
		return Response{Error: &Fault{Code: "invalid_request", Detail: err.Error()}}
	}
	response := Response{Seq: request.Seq}
	if request.Seq == 0 {
		response.Error = fault(invalidRequest("positive seq required"))
		return response
	}
	data, err := p.dispatch(ctx, request)
	if err != nil {
		response.Error = fault(err)
		return response
	}
	response.OK = true
	response.Data = data
	return response
}

func (p *peer) dispatch(ctx context.Context, r Request) (any, error) {
	if p.tenant == "" {
		if r.Op != "hello" || !policy.ValidTenant(r.Tenant) {
			return nil, invalidRequest("hello with a configured tenant is required")
		}
		hello, err := p.api.Hello(p.id, r.Tenant)
		if err == nil {
			p.tenant = r.Tenant
			p.log.Bind(time.Now(), p.id, r.Tenant)
		}
		return hello, err
	}
	if r.Tenant != "" {
		return nil, invalidRequest("tenant is already bound to the connection")
	}
	switch r.Op {
	case "ping":
		return p.api.Pong(p.id), nil
	case "drain":
		return p.drain(r)
	case "list":
		if (r.Class != "" && !r.Class.Valid()) || !validState(r.State) || r.Limit < 0 || r.Limit > 128 {
			return nil, invalidRequest("invalid job list filter")
		}
		if r.Limit == 0 {
			r.Limit = 25
		}
		return p.api.List(p.tenant, r.Class, r.State, r.After, r.Limit), nil
	case "submit", "job", "cancel", "wait":
		if !policy.ValidJob(r.ID) {
			return nil, invalidRequest("valid job ID is required")
		}
		return p.jobOperation(ctx, r, queue.Key{Tenant: p.tenant, ID: r.ID})
	default:
		return nil, invalidRequest("unknown operation")
	}
}

func (p *peer) jobOperation(ctx context.Context, r Request, key queue.Key) (any, error) {
	switch r.Op {
	case "submit":
		if r.Work == nil {
			return nil, invalidRequest("work is required")
		}
		return p.api.Submit(key, *r.Work)
	case "job":
		return p.api.Job(key)
	case "cancel":
		return p.api.Cancel(key)
	case "wait":
		if r.WaitMS < 1 || time.Duration(r.WaitMS) > MaxWait/time.Millisecond {
			return nil, invalidRequest("wait_ms must be between 1 and 5000")
		}
		acquisition, cancel := context.WithTimeout(ctx, time.Duration(r.WaitMS)*time.Millisecond)
		defer cancel()
		return p.api.Await(acquisition, key)
	default:
		return nil, invalidRequest("unknown job operation")
	}
}

// drain arms the node-wide deadline drain from a bound work connection. The
// deadline is given in milliseconds via drain_ms or deadline_ms; the default
// matches the operations API. The call returns once the drain has started.
func (p *peer) drain(r Request) (any, error) {
	ms := r.DrainMS
	if ms <= 0 {
		ms = r.DeadlineMS
	}
	if ms <= 0 {
		ms = int64(queue.DefaultDrainDeadline / time.Millisecond)
	}
	if ms < int64(queue.MinDrainDeadline/time.Millisecond) || ms > int64(queue.MaxDrainDeadline/time.Millisecond) {
		return nil, invalidRequest("drain deadline must be between 1ms and 10m")
	}
	return p.api.StartDrain(queue.DrainOptions{
		Deadline: time.Now().Add(time.Duration(ms) * time.Millisecond),
		Linger:   queue.DefaultDrainLinger,
	})
}
