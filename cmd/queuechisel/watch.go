package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"queuechisel/internal/observe"
	"queuechisel/internal/wire"
)

const spanVersion = 1

type boundary struct {
	At      time.Time       `json:"at"`
	Metrics wire.Metrics    `json:"metrics"`
	Process observe.Process `json:"process"`
}

type ping struct {
	OffsetMS int64  `json:"offset_ms"`
	Micros   int64  `json:"us"`
	Revision uint64 `json:"revision"`
}

type span struct {
	Version int        `json:"version"`
	Node    wire.Hello `json:"node"`
	First   boundary   `json:"first"`
	Last    boundary   `json:"last"`
	Pings   []ping     `json:"pings"`
}

func watchNode(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("watch", errOut)
	host := f.String("tcp", "127.0.0.1:7417", "work listener to ping on a single connection")
	api := f.String("http", "http://127.0.0.1:7418", "operations listener to sample")
	tenant := f.String("tenant", "studio", "tenant used by the ping connection")
	interval := f.Duration("interval", 100*time.Millisecond, "delay between pings")
	duration := f.Duration("duration", 2*time.Second, "duration of the sampling window")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *interval < 10*time.Millisecond || *duration < 2**interval || *duration > 2*time.Minute {
		return errors.New("watch needs an interval of at least 10ms and duration between two intervals and 2m")
	}
	session, err := wire.OpenClient(ctx, *host, *tenant, 3*time.Second)
	if err != nil {
		return err
	}
	defer session.Close()
	operator, err := checkedOperator(ctx, *api, session.Hello(), true)
	if err != nil {
		return err
	}
	defer operator.Close()
	result, err := measure(ctx, session, operator, *duration, *interval)
	if err != nil {
		return err
	}
	return pretty(out, result)
}

func measure(ctx context.Context, session *wire.Client, op *wire.Operator, duration, interval time.Duration) (span, error) {
	sample := span{
		Version: spanVersion, Node: session.Hello(),
		Pings: make([]ping, 0, 1+int(duration/interval)),
	}
	first, err := capture(ctx, op, sample.Node)
	if err != nil {
		return span{}, err
	}
	sample.First = first
	timer := time.NewTicker(interval)
	defer timer.Stop()
	end := time.NewTimer(duration)
	defer end.Stop()
	for {
		select {
		case <-ctx.Done():
			return span{}, ctx.Err()
		case <-end.C:
			sample.Last, err = capture(ctx, op, sample.Node)
			if err != nil {
				return span{}, err
			}
			if err := sample.validate(); err != nil {
				return span{}, err
			}
			return sample, nil
		case <-timer.C:
			pong, rtt, err := session.Ping(ctx)
			if err != nil {
				return span{}, fmt.Errorf("ping on session %d: %w", sample.Node.Session, err)
			}
			sample.Pings = append(sample.Pings, ping{
				OffsetMS: time.Since(sample.First.At).Milliseconds(), Micros: rtt.Microseconds(), Revision: pong.Revision,
			})
		}
	}
}

func capture(ctx context.Context, op *wire.Operator, node wire.Hello) (boundary, error) {
	health, err := op.Health(ctx)
	if err != nil {
		return boundary{}, err
	}
	if health.Instance != node.Instance || health.PID != node.PID {
		return boundary{}, errors.New("node changed during collection")
	}
	metrics, err := op.Metrics(ctx)
	if err != nil {
		return boundary{}, err
	}
	process, err := op.Process(ctx)
	if err != nil {
		return boundary{}, err
	}
	if process.PID != node.PID || process.Instance != node.Instance {
		return boundary{}, errors.New("process sample belongs to a different node")
	}
	return boundary{At: time.Now(), Metrics: metrics, Process: process}, nil
}

func (s span) validate() error {
	if s.Version != spanVersion || !s.Last.At.After(s.First.At) || len(s.Pings) == 0 || len(s.Pings) > 12500 {
		return errors.New("invalid observation window")
	}
	if s.Node.Session == 0 || s.Node.Instance == "" || s.Node.PID <= 0 {
		return errors.New("invalid observation identity")
	}
	first, last := s.First.Process, s.Last.Process
	if first.PID != s.Node.PID || last.PID != first.PID || first.Instance != s.Node.Instance || last.Instance != first.Instance {
		return errors.New("observation boundaries belong to different processes")
	}
	if s.First.Metrics.Ledger.LastEvent > s.Last.Metrics.Ledger.LastEvent {
		return errors.New("observation event counter moved backwards")
	}
	low, high := s.First.Metrics.Queue.Revision, s.Last.Metrics.Queue.Revision
	var offset int64
	for _, p := range s.Pings {
		if p.OffsetMS < offset || p.Micros < 0 || p.Revision < low || p.Revision > high {
			return errors.New("ping record is outside its observation window")
		}
		offset = p.OffsetMS
		low = p.Revision
	}
	return nil
}

type measuredPing struct {
	Count   int   `json:"count"`
	P50     int64 `json:"p50_us"`
	P95     int64 `json:"p95_us"`
	P99     int64 `json:"p99_us"`
	Maximum int64 `json:"max_us"`
}

func pingStats(samples []ping) measuredPing {
	times := make([]int64, 0, len(samples))
	for _, p := range samples {
		times = append(times, p.Micros)
	}
	slices.Sort(times)
	n := len(times)
	return measuredPing{
		Count: n, P50: times[(n*50+99)/100-1],
		P95: times[(n*95+99)/100-1], P99: times[(n*99+99)/100-1], Maximum: times[n-1],
	}
}
