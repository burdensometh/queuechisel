package wire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"queuechisel/internal/queue"
)

// DrainStatus is the operations-plane view of a drain.
type DrainStatus struct {
	queue.DrainInfo
}

// StartDrain asks the node to enter a deadline-bounded drain and returns the
// initial drain state.
func (op *Operator) StartDrain(ctx context.Context, deadline, linger time.Duration) (DrainStatus, error) {
	payload := map[string]int64{
		"deadline_ms": deadline.Milliseconds(),
		"linger_ms":   linger.Milliseconds(),
	}
	var status DrainStatus
	if err := op.postJSON(ctx, "/drain", payload, &status); err != nil {
		return DrainStatus{}, err
	}
	return status, nil
}

// DrainStatus fetches the current drain state. A false draining result means
// no drain has been armed.
func (op *Operator) DrainStatus(ctx context.Context) (DrainStatus, error) {
	var status DrainStatus
	if err := op.read(ctx, "/drain", &status); err != nil {
		return DrainStatus{}, err
	}
	return status, nil
}

func (op *Operator) postJSON(ctx context.Context, path string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	target := *op.base
	target.Path = path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := op.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxOperatorJSON+1))
	if err != nil {
		return err
	}
	if len(data) > maxOperatorJSON {
		return fmt.Errorf("operations response exceeds read limit")
	}
	if res.StatusCode != http.StatusOK {
		var fault Fault
		if json.Unmarshal(data, &fault) == nil && fault.Code != "" {
			return &RemoteError{Fault: fault}
		}
		return fmt.Errorf("operations server returned %s", res.Status)
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}
