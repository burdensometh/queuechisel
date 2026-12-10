package node

import (
	"bytes"
	"errors"
	"io"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/wire"
	"queuechisel/internal/work"
)

// InputView reports the current and retained render-input generations.
func (n *Node) InputView() wire.InputView {
	current := n.store.CurrentInputIdentity()
	generations := n.store.InputIdentities()
	return buildInputView(current, generations, nil)
}

// ReplaceInput installs a candidate named by a local path or provided bytes.
// A failed validation or read leaves the current generation and every other
// subsystem untouched.
func (n *Node) ReplaceInput(command wire.ReplaceInputCommand) (wire.InputView, error) {
	if command.Path == "" && len(command.Content) == 0 {
		return wire.InputView{}, &queue.Failure{
			Code: "invalid_request", Detail: "a render-input path or content is required",
		}
	}
	previous := n.store.CurrentInputIdentity()
	var (
		identity work.InputIdentity
		err      error
	)
	if command.Path != "" {
		identity, err = n.store.ReplaceInputPath(command.Path, command.ExpectedGeneration)
	} else {
		identity, err = n.store.ReplaceInputReader(bytes.NewReader(command.Content), command.ExpectedGeneration)
	}
	if err != nil {
		n.recordInputEvent("input_replace_failed", previous.Generation, err)
		return wire.InputView{}, inputFault(err, previous.Generation)
	}
	n.recordInputEvent("input_replaced", identity.Generation, nil)
	previousCopy := previous
	return buildInputView(identity, n.store.InputIdentities(), &previousCopy), nil
}

// ReplaceInputStream installs an uploaded candidate stream. The HTTP handler
// streams the request body straight into the ingestion path.
func (n *Node) ReplaceInputStream(reader io.Reader, expected uint64) (wire.InputView, error) {
	if reader == nil {
		return wire.InputView{}, &queue.Failure{Code: "invalid_request", Detail: "render-input body is required"}
	}
	previous := n.store.CurrentInputIdentity()
	identity, err := n.store.ReplaceInputReader(reader, expected)
	if err != nil {
		n.recordInputEvent("input_replace_failed", previous.Generation, err)
		return wire.InputView{}, inputFault(err, previous.Generation)
	}
	n.recordInputEvent("input_replaced", identity.Generation, nil)
	previousCopy := previous
	return buildInputView(identity, n.store.InputIdentities(), &previousCopy), nil
}

func buildInputView(current work.InputIdentity, generations []work.InputIdentity, previous *work.InputIdentity) wire.InputView {
	view := wire.InputView{
		InputIdentity:   current,
		Generations:     generations,
		InputGeneration: current.Generation,
		InputSHA256:     current.SHA256,
		InputSize:       current.Size,
	}
	if current.Generation != 0 {
		currentCopy := current
		view.Input = &currentCopy
		view.RenderInput = &currentCopy
		view.Current = &currentCopy
	}
	if previous != nil && previous.Generation != 0 {
		previousCopy := *previous
		view.Previous = &previousCopy
	}
	if view.Generations == nil {
		view.Generations = make([]work.InputIdentity, 0)
	}
	return view
}

func (n *Node) recordInputEvent(kind string, generation uint64, cause error) {
	event := observe.Event{
		Time: time.Now(), Kind: kind, Class: policy.Render, InputGeneration: generation,
	}
	if cause != nil {
		event.Message = publicError(cause).Error()
	}
	n.ledger.Event(event)
}

// inputFault maps ingestion failures to the operations fault vocabulary.
func inputFault(err error, currentGeneration uint64) error {
	var conflict *artifact.InputConflictError
	if errors.As(err, &conflict) {
		return &queue.Failure{
			Code: "stale_input", Detail: err.Error(), Revision: conflict.Current,
		}
	}
	if errors.Is(err, artifact.ErrInputConflict) {
		return &queue.Failure{
			Code: "stale_input", Detail: err.Error(), Revision: currentGeneration,
		}
	}
	return &queue.Failure{Code: "invalid_input", Detail: err.Error()}
}
