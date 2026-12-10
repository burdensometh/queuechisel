package node

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/wire"
)

type Config struct {
	TCP         string
	HTTP        string
	Data        string
	Quota       int64
	Events      int
	Sessions    int
	Idle        time.Duration
	Write       time.Duration
	Policy      policy.Config
	RenderInput string
}

func Defaults() Config {
	return Config{
		TCP: "127.0.0.1:7417", HTTP: "127.0.0.1:7418",
		Data: "var", Quota: 256 << 20, Events: 4096, Sessions: wire.DefaultSessions,
		Idle: 90 * time.Second, Write: 10 * time.Second, Policy: policy.Default(),
	}
}

func loopback(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if port == "" {
		return errors.New("a port is required")
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || addr.Zone() != "" || !addr.Unmap().IsLoopback() {
		return errors.New("a numeric loopback address is required")
	}
	return nil
}

func (c Config) Validate() error {
	for _, address := range []string{c.TCP, c.HTTP} {
		if err := loopback(address); err != nil {
			return fmt.Errorf("listen %q: %w", address, err)
		}
	}
	if c.Data == "" {
		return errors.New("data directory is required")
	}
	if c.Quota < artifact.MinQuota || c.Quota > artifact.MaxQuota {
		return fmt.Errorf("artifact capacity must be between %d and %d bytes", artifact.MinQuota, artifact.MaxQuota)
	}
	if c.Events < observe.MinEvents || c.Events > observe.MaxEvents {
		return fmt.Errorf("events must be between %d and %d", observe.MinEvents, observe.MaxEvents)
	}
	if c.Sessions < 1 || c.Sessions > wire.MaxSessions {
		return fmt.Errorf("sessions must be between 1 and %d", wire.MaxSessions)
	}
	if c.Idle < time.Second || c.Idle > time.Hour || c.Write < time.Second || c.Write > time.Minute {
		return errors.New("idle must be 1s–1h and write timeout must be 1s–1m")
	}
	return c.Policy.Validate()
}
