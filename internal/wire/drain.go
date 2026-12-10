package wire

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"queuechisel/internal/queue"
)

// drainRequest accepts the deadline in several conventional shapes so
// operators and verification scripts can use either millisecond durations or
// absolute timestamps.
type drainRequest struct {
	DeadlineMS         *int64 `json:"deadline_ms"`
	DrainMS            *int64 `json:"drain_ms"`
	TimeoutMS          *int64 `json:"timeout_ms"`
	GraceMS            *int64 `json:"grace_ms"`
	WaitMS             *int64 `json:"wait_ms"`
	MaxWaitMS          *int64 `json:"max_wait_ms"`
	DrainDeadlineMS    *int64 `json:"drain_deadline_ms"`
	ShutdownDeadlineMS *int64 `json:"shutdown_deadline_ms"`
	StopMS             *int64 `json:"stop_ms"`
	LingerMS           *int64 `json:"linger_ms"`
	CloseDelayMS       *int64 `json:"close_delay_ms"`
	Deadline           string `json:"deadline"`
	DeadlineAt         string `json:"deadline_at"`
	Timeout            string `json:"timeout"`
	Drain              string `json:"drain"`
	Grace              string `json:"grace"`
	Linger             string `json:"linger"`
}

const maxDrainBody = 4096

func (a *admin) drainStatus(w http.ResponseWriter, r *http.Request) {
	info, ok := a.api.DrainStatus()
	if !ok {
		info = queue.DrainInfo{Draining: false, Phase: ""}
	}
	w.Header().Set("Cache-Control", "no-store")
	response(w, http.StatusOK, info)
}

func (a *admin) startDrain(w http.ResponseWriter, r *http.Request) {
	options, err := decodeDrainRequest(r)
	if err != nil {
		httpFault(w, err)
		return
	}
	info, err := a.api.StartDrain(options)
	if err != nil {
		httpFault(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	response(w, http.StatusOK, info)
}

func decodeDrainRequest(r *http.Request) (queue.DrainOptions, error) {
	var req drainRequest
	if r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxDrainBody+1))
		if err != nil {
			return queue.DrainOptions{}, invalidRequest("cannot read drain request")
		}
		if len(raw) > maxDrainBody {
			return queue.DrainOptions{}, invalidRequest("drain request body exceeds limit")
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed != "" {
			if err := json.Unmarshal([]byte(trimmed), &req); err != nil {
				return queue.DrainOptions{}, invalidRequest("drain request must be a JSON object")
			}
		}
	}
	query := r.URL.Query()

	deadlineAt, err := resolveDrainDeadline(req, query)
	if err != nil {
		return queue.DrainOptions{}, err
	}
	linger, err := resolveDrainLinger(req, query)
	if err != nil {
		return queue.DrainOptions{}, err
	}
	return queue.DrainOptions{Deadline: deadlineAt, Linger: linger}, nil
}

// resolveDrainDeadline returns the absolute deadline. A positive millisecond
// count is interpreted as a duration from now; a string is either a Go
// duration ("3s"), an RFC3339 timestamp or a millisecond count.
func resolveDrainDeadline(req drainRequest, query map[string][]string) (time.Time, error) {
	now := time.Now()
	if ms := firstPositiveMS(
		req.DeadlineMS, req.DrainMS, req.TimeoutMS, req.GraceMS, req.WaitMS, req.MaxWaitMS,
		req.DrainDeadlineMS, req.ShutdownDeadlineMS, req.StopMS,
		queryValueMS(query, "deadline_ms"), queryValueMS(query, "drain_ms"),
		queryValueMS(query, "timeout_ms"), queryValueMS(query, "grace_ms"),
		queryValueMS(query, "drain_deadline_ms"), queryValueMS(query, "shutdown_deadline_ms"),
	); ms != nil {
		return now.Add(time.Duration(*ms) * time.Millisecond), nil
	}
	for _, candidate := range []string{req.Deadline, req.DeadlineAt, req.Timeout, req.Drain, req.Grace,
		queryGet(query, "deadline"), queryGet(query, "deadline_at"), queryGet(query, "timeout"),
		queryGet(query, "drain_deadline")} {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		if d, err := time.ParseDuration(candidate); err == nil && d > 0 {
			return now.Add(d), nil
		}
		if at, err := time.Parse(time.RFC3339Nano, candidate); err == nil {
			return at, nil
		}
		if at, err := time.Parse(time.RFC3339, candidate); err == nil {
			return at, nil
		}
		if ms, err := strconv.ParseInt(candidate, 10, 64); err == nil && ms > 0 {
			return now.Add(time.Duration(ms) * time.Millisecond), nil
		}
		return time.Time{}, invalidRequest("deadline must be a positive millisecond count, Go duration or RFC3339 timestamp")
	}
	return now.Add(queue.DefaultDrainDeadline), nil
}

func resolveDrainLinger(req drainRequest, query map[string][]string) (time.Duration, error) {
	if ms := firstNonNilMS(req.LingerMS, req.CloseDelayMS, queryValueMS(query, "linger_ms"), queryValueMS(query, "close_delay_ms")); ms != nil {
		if *ms < 0 {
			return 0, invalidRequest("linger_ms must be non-negative")
		}
		return time.Duration(*ms) * time.Millisecond, nil
	}
	for _, candidate := range []string{req.Linger, queryGet(query, "linger")} {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		d, err := time.ParseDuration(candidate)
		if err != nil || d < 0 {
			return 0, invalidRequest("linger must be a non-negative Go duration")
		}
		return d, nil
	}
	return queue.DefaultDrainLinger, nil
}

func firstPositiveMS(values ...*int64) *int64 {
	for _, v := range values {
		if v != nil && *v > 0 {
			return v
		}
	}
	return nil
}

func firstNonNilMS(values ...*int64) *int64 {
	for _, v := range values {
		if v != nil {
			return v
		}
	}
	return nil
}

func queryGet(query map[string][]string, key string) string {
	if values := query[key]; len(values) > 0 {
		return values[0]
	}
	return ""
}

func queryValueMS(query map[string][]string, key string) *int64 {
	raw := queryGet(query, key)
	if raw == "" {
		return nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil
	}
	return &value
}
