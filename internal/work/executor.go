package work

import (
	"context"
	"errors"
	"fmt"
	"io"

	"queuechisel/internal/policy"
)

type Source interface {
	ReadAt(p []byte, off int64) (int, error)
	Size() int64
}

type Reporter func(Progress)

type Executor struct {
	source Source
}

func New(source Source) Executor {
	return Executor{source: source}
}

// WithSource returns an executor that reads render windows from source instead
// of the default source. The node uses this to run each job against the
// generation pinned at acceptance.
func (e Executor) WithSource(source Source) Executor {
	return Executor{source: source}
}

func (e Executor) Run(ctx context.Context, spec Spec, output io.Writer, report Reporter) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	switch spec.Class {
	case policy.Interactive:
		return runInteractive(ctx, spec, output, report)
	case policy.Scan:
		return runScan(ctx, spec, output, report)
	case policy.Render:
		if e.source == nil || e.source.Size() < int64(spec.Effort) {
			return errors.New("render source does not hold one block")
		}
		return e.runRender(ctx, spec, output, report)
	default:
		return fmt.Errorf("unknown work class: %s", spec.Class)
	}
}

func writeAll(w io.Writer, p []byte) error {
	n, err := w.Write(p)
	if err == nil && n != len(p) {
		return io.ErrShortWrite
	}
	return err
}
