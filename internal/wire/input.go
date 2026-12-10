package wire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"queuechisel/internal/work"
)

// InputView is the operations representation of the render-input generations.
// The current identity is flattened onto the top level (generation, size,
// sha256) and also available under input/current for callers that prefer a
// nested object.
type InputView struct {
	work.InputIdentity
	Input           *work.InputIdentity  `json:"input,omitempty"`
	RenderInput     *work.InputIdentity  `json:"render_input,omitempty"`
	Current         *work.InputIdentity  `json:"current,omitempty"`
	Previous        *work.InputIdentity  `json:"previous,omitempty"`
	Generations     []work.InputIdentity `json:"generations"`
	InputGeneration uint64               `json:"input_generation,omitempty"`
	InputSHA256     string               `json:"input_sha256,omitempty"`
	InputSize       int64                `json:"input_size,omitempty"`
}

// ReplaceInputCommand is the node-side replacement request. Either Path is
// set (server reads a local candidate file) or Content is set (uploaded
// bytes). ExpectedGeneration optionally guards the swap.
type ReplaceInputCommand struct {
	Path               string
	ExpectedGeneration uint64
	Content            []byte
}

// InputStatus fetches the current and retained render-input generations.
func (op *Operator) InputStatus(ctx context.Context) (InputView, error) {
	var view InputView
	if err := op.read(ctx, "/render-input", &view); err != nil {
		return InputView{}, err
	}
	return view, nil
}

// ReplaceInputPath installs the local file at path as the next generation.
func (op *Operator) ReplaceInputPath(ctx context.Context, path string, expected uint64) (InputView, error) {
	body := map[string]any{"path": path}
	if expected != 0 {
		body["expected_generation"] = expected
	}
	return op.replaceInput(ctx, body)
}

// ReplaceInputContent uploads raw candidate bytes as the next generation.
func (op *Operator) ReplaceInputContent(ctx context.Context, content []byte) (InputView, error) {
	target := *op.base
	target.Path = "/render-input"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), bytes.NewReader(content))
	if err != nil {
		return InputView{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := op.client.Do(req)
	if err != nil {
		return InputView{}, err
	}
	defer res.Body.Close()
	return decodeInputResponse(res)
}

func (op *Operator) replaceInput(ctx context.Context, body any) (InputView, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return InputView{}, err
	}
	target := *op.base
	target.Path = "/render-input"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), bytes.NewReader(data))
	if err != nil {
		return InputView{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := op.client.Do(req)
	if err != nil {
		return InputView{}, err
	}
	defer res.Body.Close()
	return decodeInputResponse(res)
}

func decodeInputResponse(res *http.Response) (InputView, error) {
	data, err := io.ReadAll(io.LimitReader(res.Body, maxOperatorJSON+1))
	if err != nil {
		return InputView{}, err
	}
	if len(data) > maxOperatorJSON {
		return InputView{}, errors.New("input response exceeds read limit")
	}
	if res.StatusCode != http.StatusOK {
		var fault Fault
		if json.Unmarshal(data, &fault) == nil && fault.Code != "" {
			return InputView{}, &RemoteError{Fault: fault}
		}
		return InputView{}, fmt.Errorf("operations server returned %s", res.Status)
	}
	var view InputView
	if err := json.Unmarshal(data, &view); err != nil {
		return InputView{}, err
	}
	return view, nil
}

// InputCommandTimeout bounds CLI-driven replacement, including ingestion of
// large candidates.
const InputCommandTimeout = 2 * time.Minute
