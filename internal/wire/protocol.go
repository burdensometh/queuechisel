package wire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"time"

	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

const (
	MaxFrame        = 4096
	MaxRequestFrame = 256 << 10
	DefaultSessions = 64
	MaxSessions     = 256
	MaxWait         = 5 * time.Second
	MaxBatchItems   = queue.MaxBatchItems
)

type Request struct {
	Seq    uint64       `json:"seq"`
	Op     string       `json:"op"`
	Tenant string       `json:"tenant,omitempty"`
	ID     string       `json:"id,omitempty"`
	Work   *work.Spec   `json:"work,omitempty"`
	WaitMS int          `json:"wait_ms,omitempty"`
	After  uint64       `json:"after,omitempty"`
	Limit  int          `json:"limit,omitempty"`
	Class  policy.Class `json:"class,omitempty"`
	State  queue.State  `json:"state,omitempty"`

	// Group admission payloads. The canonical op is "batch" with "jobs";
	// the alternate keys and op names are accepted for protocol compatibility.
	Batch    []queue.BatchItem `json:"batch,omitempty"`
	Jobs     []queue.BatchItem `json:"jobs,omitempty"`
	Items    []queue.BatchItem `json:"items,omitempty"`
	Group    []queue.BatchItem `json:"group,omitempty"`
	Entries  []queue.BatchItem `json:"entries,omitempty"`
	Tasks    []queue.BatchItem `json:"tasks,omitempty"`
	Requests []queue.BatchItem `json:"requests,omitempty"`
}

type Response struct {
	Seq   uint64 `json:"seq"`
	OK    bool   `json:"ok"`
	Data  any    `json:"data,omitempty"`
	Error *Fault `json:"error,omitempty"`
}

type Fault struct {
	Code     string `json:"code"`
	Detail   string `json:"detail"`
	Revision uint64 `json:"revision,omitempty"`
	// Index is the zero-based batch position of the failing item; it is 0
	// for faults not tied to a batch item (and is always emitted).
	Index int    `json:"index"`
	JobID string `json:"job_id,omitempty"`
}

type Hello struct {
	Session  uint64 `json:"session"`
	Tenant   string `json:"tenant"`
	Instance string `json:"instance"`
	PID      int    `json:"pid"`
	Revision uint64 `json:"revision"`
}

type Pong struct {
	Session    uint64    `json:"session"`
	Revision   uint64    `json:"revision"`
	ServerTime time.Time `json:"server_time"`
}

type JobAPI interface {
	Hello(uint64, string) (Hello, error)
	Pong(uint64) Pong
	Submit(queue.Key, work.Spec) (queue.Receipt, error)
	BatchSubmit(string, []queue.BatchItem) (queue.BatchResult, error)
	Job(queue.Key) (queue.Job, error)
	Cancel(queue.Key) (queue.Job, error)
	List(string, policy.Class, queue.State, uint64, int) queue.Page
	Await(context.Context, queue.Key) (queue.Job, error)
}

type SessionLog interface {
	Open(time.Time, uint64)
	Refuse(time.Time)
	Bind(time.Time, uint64, string)
	Close(time.Time, uint64, string)
	Request(time.Time, uint64, time.Duration, int, int, bool)
}

var errFrameSize = errors.New("request exceeds frame limit")
var errIncomplete = errors.New("connection ended in the middle of a frame")

func readFrame(in *bufio.Reader) ([]byte, int, error) {
	frame, err := in.ReadSlice('\n')
	n := len(frame)
	if errors.Is(err, bufio.ErrBufferFull) || n > MaxRequestFrame {
		return nil, n, errFrameSize
	}
	if errors.Is(err, io.EOF) && n != 0 {
		return nil, n, errIncomplete
	}
	if err != nil {
		return nil, n, err
	}
	return bytes.TrimSpace(frame), n, nil
}

func writeFrame(out io.Writer, response Response) (int, error) {
	data, err := json.Marshal(response)
	if err != nil {
		return 0, err
	}
	data = append(data, '\n')
	n, err := out.Write(data)
	if n < len(data) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func send(conn net.Conn, response Response, timeout time.Duration) (int, error) {
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return 0, err
	}
	return writeFrame(conn, response)
}

func fault(err error) *Fault {
	var failure *queue.Failure
	if errors.As(err, &failure) {
		return &Fault{
			Code:     failure.Code,
			Detail:   failure.Detail,
			Revision: failure.Revision,
			Index:    failure.Index,
			JobID:    failure.JobID,
		}
	}
	var invalid *policy.Invalid
	if errors.As(err, &invalid) {
		return &Fault{Code: "invalid_policy", Detail: invalid.Error()}
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return &Fault{Code: "wait_expired", Detail: "work is still active or queued"}
	case errors.Is(err, context.Canceled):
		return &Fault{Code: "canceled", Detail: "request canceled"}
	default:
		return &Fault{Code: "internal", Detail: "operation could not be completed"}
	}
}

func invalidRequest(detail string) error {
	return &queue.Failure{Code: "invalid_request", Detail: detail}
}

func validState(state queue.State) bool {
	switch state {
	case "", queue.Queued, queue.Running, queue.Canceling, queue.Succeeded, queue.Failed, queue.Canceled:
		return true
	default:
		return false
	}
}

func parseUint(s string, limit uint64) (uint64, error) {
	if s == "" {
		return 0, nil
	}
	value, err := strconv.ParseUint(s, 10, 64)
	if err != nil || value > limit {
		return 0, invalidRequest("invalid numeric value")
	}
	return value, nil
}
