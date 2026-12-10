package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/node"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: queuechisel serve|drain|defaults|inspect|run|load|watch|compare")
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:], out, errOut)
	case "drain":
		return drainNode(ctx, args[1:], out, errOut)
	case "defaults":
		if len(args) != 1 {
			return errors.New("defaults does not take arguments")
		}
		return pretty(out, policy.Default())
	case "inspect":
		if len(args) != 2 {
			return errors.New("usage: queuechisel inspect PATH")
		}
		return inspect(args[1], out)
	case "run":
		return runWork(ctx, args[1:], out, errOut)
	case "load":
		return loadNode(ctx, args[1:], out, errOut)
	case "watch":
		return watchNode(ctx, args[1:], out, errOut)
	case "compare":
		return compareSpans(args[1:], out, errOut)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func flags(name string, errOut io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(errOut)
	return f
}

func pretty(w io.Writer, value any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(value)
}

func serve(ctx context.Context, args []string, out, errOut io.Writer) error {
	cfg := node.Defaults()
	f := flags("serve", errOut)
	f.StringVar(&cfg.TCP, "tcp", cfg.TCP, "numeric loopback TCP listener")
	f.StringVar(&cfg.HTTP, "http", cfg.HTTP, "numeric loopback operations listener")
	f.StringVar(&cfg.Data, "data", cfg.Data, "parent directory for process-local artifacts")
	f.IntVar(&cfg.Sessions, "sessions", cfg.Sessions, "max simultaneous work connections")
	f.IntVar(&cfg.Events, "events", cfg.Events, "event history capacity")
	f.Int64Var(&cfg.Quota, "artifact-bytes", cfg.Quota, "bytes reserved or published per process")
	f.DurationVar(&cfg.Idle, "idle", cfg.Idle, "work connection inactivity timeout")
	f.DurationVar(&cfg.Write, "write-timeout", cfg.Write, "work response write timeout")
	f.DurationVar(&cfg.DrainDeadline, "drain", cfg.DrainDeadline, "on SIGINT/SIGTERM enter a deadline drain instead of immediate shutdown (0 disables)")
	path := f.String("policy", "", "startup policy document")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("serve expects flags only")
	}
	config, err := policy.ReadConfig(*path)
	if err != nil {
		return err
	}
	cfg.Policy = config
	n, err := node.Start(cfg)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(n.Startup()); err != nil {
		return errors.Join(err, closeNode(n))
	}
	select {
	case <-ctx.Done():
		if cfg.DrainDeadline > 0 {
			// Graceful signal shutdown: arm the same deadline drain the
			// operations API uses and let the orchestrator close the node
			// after leases settle or the deadline expires.
			_, drainErr := n.StartDrain(queue.DrainOptions{
				Deadline: time.Now().Add(cfg.DrainDeadline),
				Linger:   queue.DefaultDrainLinger,
			})
			if drainErr != nil {
				return errors.Join(drainErr, closeNode(n))
			}
			waitCtx, cancel := context.WithTimeout(context.Background(), cfg.DrainDeadline+30*time.Second)
			defer cancel()
			select {
			case <-n.Done():
			case <-waitCtx.Done():
				return errors.Join(waitCtx.Err(), closeNode(n))
			}
		}
	case err = <-n.Errors():
	}
	return errors.Join(err, closeNode(n))
}

func closeNode(n *node.Node) error {
	closing, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return n.Close(closing)
}

func inspect(path string, out io.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	result, err := artifact.Inspect(f)
	if err != nil {
		return err
	}
	return pretty(out, result)
}
