package policy

type Change struct {
	Tenant string `json:"tenant,omitempty"`
	Class  Class  `json:"class,omitempty"`
	Scope  string `json:"scope"`
	Before *Lane  `json:"before,omitempty"`
	After  *Lane  `json:"after,omitempty"`
}

func Differences(before, after Config) []Change {
	changes := make([]Change, 0)
	oldNode := Lane{Active: before.Parallel, Queued: before.Queued}
	newNode := Lane{Active: after.Parallel, Queued: after.Queued}
	if oldNode != newNode {
		changes = append(changes, Change{Scope: "node", Before: &oldNode, After: &newNode})
	}
	if before.Retained != after.Retained {
		changes = append(changes, Change{Scope: "retained", Before: &Lane{Queued: before.Retained}, After: &Lane{Queued: after.Retained}})
	}
	for _, class := range Classes() {
		a, b := before.Lanes[class], after.Lanes[class]
		if a != b {
			changes = append(changes, Change{Scope: "default", Class: class, Before: &a, After: &b})
		}
	}
	for _, name := range before.Names() {
		if _, exists := after.Tenants[name]; !exists {
			old := tenantLimits(before.Tenants[name])
			changes = append(changes, Change{Tenant: name, Scope: "tenant", Before: &old})
		}
	}
	for _, name := range after.Names() {
		a, exists := before.Tenants[name]
		b := after.Tenants[name]
		newLimit := tenantLimits(b)
		if !exists {
			changes = append(changes, Change{Tenant: name, Scope: "tenant", After: &newLimit})
			continue
		}
		oldLimit := tenantLimits(a)
		if oldLimit != newLimit {
			changes = append(changes, Change{Tenant: name, Scope: "tenant", Before: &oldLimit, After: &newLimit})
		}
		for _, class := range Classes() {
			x, y := before.Lane(name, class), after.Lane(name, class)
			if x != y {
				changes = append(changes, Change{Tenant: name, Class: class, Scope: "lane", Before: &x, After: &y})
			}
		}
	}
	return changes
}

func tenantLimits(tenant Tenant) Lane {
	return Lane{Weight: tenant.Weight, Active: tenant.Active, Queued: tenant.Queued}
}
