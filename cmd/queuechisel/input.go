package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"queuechisel/internal/wire"
)

// inputCommand inspects or online-replaces the node's render input over the
// operations listener. With no -path it prints the current generations.
func inputCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("input", errOut)
	api := f.String("http", "http://127.0.0.1:7418", "node operations endpoint")
	apiAlt := f.String("api", "", "alias for -http")
	path := f.String("path", "", "candidate render-input file to install")
	pathAlt := f.String("file", "", "alias for -path")
	pathInput := f.String("input", "", "alias for -path")
	expected := f.Uint64("expected", 0, "require the current input generation before replacing")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 1 {
		return errors.New("input takes at most one positional candidate path")
	}
	if *apiAlt != "" {
		*api = *apiAlt
	}
	candidate := *path
	for _, alt := range []string{*pathAlt, *pathInput} {
		if candidate == "" && alt != "" {
			candidate = alt
		}
	}
	if candidate == "" && f.NArg() == 1 {
		candidate = f.Arg(0)
	}
	op, err := wire.NewOperator(*api, wire.InputCommandTimeout)
	if err != nil {
		return err
	}
	defer op.Close()

	requestCtx, cancel := context.WithTimeout(ctx, wire.InputCommandTimeout+5*time.Second)
	defer cancel()
	if candidate == "" {
		view, err := op.InputStatus(requestCtx)
		if err != nil {
			return err
		}
		return pretty(out, view)
	}
	view, err := op.ReplaceInputPath(requestCtx, candidate, *expected)
	if err != nil {
		var remote *wire.RemoteError
		if errors.As(err, &remote) {
			return fmt.Errorf("input replacement rejected: %s", remote.Fault.Detail)
		}
		return err
	}
	return pretty(out, view)
}
