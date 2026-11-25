package policy

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
)

type Class string

const (
	Interactive Class = "interactive"
	Scan        Class = "scan"
	Render      Class = "render"
)

func Classes() []Class {
	return []Class{Interactive, Scan, Render}
}

func (c Class) Valid() bool {
	return c == Interactive || c == Scan || c == Render
}

const (
	MaxWorkers  = 32
	MaxTenants  = 64
	MaxQueued   = 32768
	MaxRetained = 32768
	MaxWeight   = 128
)

type Lane struct {
	Weight int `json:"weight"`
	Active int `json:"active"`
	Queued int `json:"queued"`
}

type Tenant struct {
	Weight int            `json:"weight"`
	Active int            `json:"active"`
	Queued int            `json:"queued"`
	Lanes  map[Class]Lane `json:"lanes,omitempty"`
}

type Config struct {
	Parallel int               `json:"parallel"`
	Queued   int               `json:"queued"`
	Retained int               `json:"retained"`
	Lanes    map[Class]Lane    `json:"lanes"`
	Tenants  map[string]Tenant `json:"tenants"`
}

type Revision struct {
	Version uint64 `json:"version"`
	Config  Config `json:"config"`
}

type Update struct {
	Expected uint64 `json:"expected"`
	Config   Config `json:"config"`
}

func Default() Config {
	return Config{
		Parallel: 4,
		Queued:   1024,
		Retained: 512,
		Lanes: map[Class]Lane{
			Interactive: {Weight: 6, Active: 4, Queued: 128},
			Scan:        {Weight: 2, Active: 4, Queued: 256},
			Render:      {Weight: 1, Active: 4, Queued: 256},
		},
		Tenants: map[string]Tenant{
			"studio":  {Weight: 3, Active: 4, Queued: 512},
			"archive": {Weight: 1, Active: 3, Queued: 256},
		},
	}
}

func (c Config) Lane(tenant string, class Class) Lane {
	if override, ok := c.Tenants[tenant].Lanes[class]; ok {
		return override
	}
	return c.Lanes[class]
}

func (c Config) Names() []string {
	return slices.Sorted(maps.Keys(c.Tenants))
}

func (c Config) Clone() Config {
	c.Lanes = maps.Clone(c.Lanes)
	c.Tenants = maps.Clone(c.Tenants)
	for name, tenant := range c.Tenants {
		tenant.Lanes = maps.Clone(tenant.Lanes)
		c.Tenants[name] = tenant
	}
	return c
}

var tenantPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
var jobPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

func ValidTenant(name string) bool {
	return tenantPattern.MatchString(name)
}

func ValidJob(id string) bool {
	return jobPattern.MatchString(id)
}

type Invalid struct {
	Field  string
	Reason string
}

func (e *Invalid) Error() string {
	return e.Field + ": " + e.Reason
}

func between(name string, value, min, max int) error {
	if value < min || value > max {
		return &Invalid{Field: name, Reason: fmt.Sprintf("must be between %d and %d", min, max)}
	}
	return nil
}

func validateLane(name string, lane Lane) error {
	if err := between(name+".weight", lane.Weight, 1, MaxWeight); err != nil {
		return err
	}
	if err := between(name+".active", lane.Active, 0, MaxWorkers); err != nil {
		return err
	}
	return between(name+".queued", lane.Queued, 0, MaxQueued)
}

func (c Config) Validate() error {
	if err := between("parallel", c.Parallel, 1, MaxWorkers); err != nil {
		return err
	}
	if err := between("queued", c.Queued, 1, MaxQueued); err != nil {
		return err
	}
	if err := between("retained", c.Retained, 1, MaxRetained); err != nil {
		return err
	}
	for _, class := range Classes() {
		if err := validateLane("lanes."+string(class), c.Lanes[class]); err != nil {
			return err
		}
	}
	for class := range c.Lanes {
		if !class.Valid() {
			return &Invalid{Field: "lanes", Reason: "unknown work class " + string(class)}
		}
	}
	if err := between("tenants", len(c.Tenants), 1, MaxTenants); err != nil {
		return err
	}
	for _, name := range c.Names() {
		t := c.Tenants[name]
		field := "tenants." + name
		if !ValidTenant(name) {
			return &Invalid{Field: field, Reason: "invalid tenant name"}
		}
		if err := between(field+".weight", t.Weight, 1, MaxWeight); err != nil {
			return err
		}
		if err := between(field+".active", t.Active, 0, MaxWorkers); err != nil {
			return err
		}
		if err := between(field+".queued", t.Queued, 0, MaxQueued); err != nil {
			return err
		}
		for class, lane := range t.Lanes {
			if !class.Valid() {
				return &Invalid{Field: field + ".lanes", Reason: "unknown work class " + string(class)}
			}
			if err := validateLane(field+".lanes."+string(class), lane); err != nil {
				return err
			}
		}
	}
	return nil
}
