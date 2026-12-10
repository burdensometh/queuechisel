package wire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

const MaxReply = 1 << 20

type RemoteError struct {
	Fault Fault
}

func (e *RemoteError) Error() string {
	return e.Fault.Code + ": " + e.Fault.Detail
}

type Client struct {
	conn    net.Conn
	in      *bufio.Reader
	seq     uint64
	hello   Hello
	failed  bool
	timeout time.Duration
}

func OpenClient(ctx context.Context, address, tenant string, timeout time.Duration) (*Client, error) {
	if !policy.ValidTenant(tenant) {
		return nil, errors.New("invalid tenant")
	}
	if err := localAddress(address); err != nil {
		return nil, err
	}
	dial := net.Dialer{Timeout: timeout}
	conn, err := dial.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	client := &Client{conn: conn, in: bufio.NewReaderSize(conn, MaxReply), timeout: timeout}
	if err := client.request(ctx, Request{Op: "hello", Tenant: tenant}, &client.hello); err != nil {
		conn.Close()
		return nil, err
	}
	if client.hello.Session == 0 || client.hello.Instance == "" || client.hello.Tenant != tenant {
		conn.Close()
		return nil, errors.New("invalid session identity")
	}
	return client, nil
}

func localAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.Unmap().IsLoopback() || ip.Zone() != "" || port == "" {
		return errors.New("only numeric loopback addresses are accepted")
	}
	return nil
}

func (c *Client) Hello() Hello {
	return c.hello
}

func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) Ping(ctx context.Context) (Pong, time.Duration, error) {
	var pong Pong
	begin := time.Now()
	err := c.request(ctx, Request{Op: "ping"}, &pong)
	if err == nil && pong.Session != c.hello.Session {
		err = errors.New("peer changed session")
	}
	return pong, time.Since(begin), err
}

func (c *Client) Submit(ctx context.Context, id string, spec work.Spec) (queue.Receipt, error) {
	var receipt queue.Receipt
	err := c.request(ctx, Request{Op: "submit", ID: id, Work: &spec}, &receipt)
	if err == nil && (receipt.Job.ID != id || receipt.Job.Tenant != c.hello.Tenant || receipt.Job.Serial == 0 || receipt.Job.Spec != spec) {
		err = errors.New("work receipt mismatch")
	}
	return receipt, err
}

// SubmitBatch sends one atomic group admission and validates that the reply
// contains one ordered receipt per requested item.
func (c *Client) SubmitBatch(ctx context.Context, items []queue.BatchItem) (BatchReply, error) {
	var reply BatchReply
	err := c.request(ctx, Request{Op: OpBatch, Jobs: items}, &reply)
	if err != nil {
		return BatchReply{}, err
	}
	if reply.Count != len(items) || len(reply.Receipts) != len(items) {
		return BatchReply{}, errors.New("batch receipt count mismatch")
	}
	for i, receipt := range reply.Receipts {
		if receipt.ID != items[i].ID || receipt.Tenant != c.hello.Tenant || receipt.Serial == 0 {
			return BatchReply{}, errors.New("batch receipt identity mismatch")
		}
	}
	return reply, nil
}

// SubmitGroup is an alias for SubmitBatch.
func (c *Client) SubmitGroup(ctx context.Context, items []queue.BatchItem) (BatchReply, error) {
	return c.SubmitBatch(ctx, items)
}

func (c *Client) Lookup(ctx context.Context, id string) (queue.Job, error) {
	var job queue.Job
	err := c.request(ctx, Request{Op: "job", ID: id}, &job)
	if err == nil && (job.ID != id || job.Tenant != c.hello.Tenant || job.Serial == 0) {
		err = errors.New("job lookup identity mismatch")
	}
	return job, err
}

func (c *Client) Await(ctx context.Context, id string, delay time.Duration) (queue.Job, error) {
	var job queue.Job
	if delay <= 0 || delay > MaxWait {
		return job, errors.New("work wait must be positive and at most five seconds")
	}
	r := Request{Op: "wait", ID: id, WaitMS: int(max(1, delay.Milliseconds()))}
	err := c.request(ctx, r, &job)
	if err == nil && (job.ID != id || job.Tenant != c.hello.Tenant || !job.State.Terminal()) {
		err = errors.New("terminal receipt mismatch")
	}
	return job, err
}

func (c *Client) request(ctx context.Context, r Request, out any) error {
	if c.failed {
		return errors.New("session can no longer be used after a protocol or transport error")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.seq++
	r.Seq = c.seq
	timeout := c.timeout + time.Duration(r.WaitMS)*time.Millisecond
	until := time.Now().Add(timeout)
	if bound, ok := ctx.Deadline(); ok && bound.Before(until) {
		until = bound
	}
	if err := c.conn.SetDeadline(until); err != nil {
		return c.breakSession(err)
	}
	expired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		c.conn.SetDeadline(time.Now())
		close(expired)
	})
	defer func() {
		if !stop() {
			<-expired
		}
	}()
	if err := json.NewEncoder(c.conn).Encode(r); err != nil {
		return c.breakSession(err)
	}
	data, err := c.in.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			err = fmt.Errorf("response exceeds %d bytes", MaxReply)
		}
		return c.breakSession(err)
	}
	var reply struct {
		Seq   uint64          `json:"seq"`
		OK    bool            `json:"ok"`
		Error *Fault          `json:"error"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &reply); err != nil {
		return c.breakSession(err)
	}
	if reply.Seq != r.Seq {
		if r.Op == "hello" && reply.Seq == 0 && reply.Error != nil && reply.Error.Code == "connection_limit" {
			return &RemoteError{Fault: *reply.Error}
		}
		return c.breakSession(errors.New("response sequence mismatch"))
	}
	if !reply.OK && reply.Error != nil {
		return &RemoteError{Fault: *reply.Error}
	}
	if !reply.OK || reply.Error != nil || len(reply.Data) == 0 {
		return c.breakSession(io.ErrUnexpectedEOF)
	}
	if err := json.Unmarshal(reply.Data, out); err != nil {
		return c.breakSession(err)
	}
	return nil
}

func (c *Client) breakSession(err error) error {
	c.failed = true
	return err
}
