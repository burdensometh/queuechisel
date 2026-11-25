package observe

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const cgroupRoot = "/sys/fs/cgroup"
const counterMax = 32 << 10

type Isolation struct {
	CPUUsageMicros      *uint64 `json:"cpu_usage_us,omitempty"`
	CPUUserMicros       *uint64 `json:"cpu_user_us,omitempty"`
	CPUSystemMicros     *uint64 `json:"cpu_system_us,omitempty"`
	CPUThrottledMicros  *uint64 `json:"cpu_throttled_us,omitempty"`
	CPUPeriods          *uint64 `json:"cpu_periods,omitempty"`
	CPUThrottledPeriods *uint64 `json:"cpu_throttled_periods,omitempty"`
	CPUQuotaMicros      *uint64 `json:"cpu_quota_us,omitempty"`
	CPUPeriodMicros     *uint64 `json:"cpu_period_us,omitempty"`
	MemoryBytes         *uint64 `json:"memory_bytes,omitempty"`
	MemoryLimitBytes    *uint64 `json:"memory_limit_bytes,omitempty"`
	Tasks               *uint64 `json:"tasks,omitempty"`
	TaskLimit           *uint64 `json:"task_limit,omitempty"`
}

func (p *Process) isolation() {
	data, err := boundedFile("/proc/self/cgroup")
	if err != nil {
		p.addError("cgroup", err)
		return
	}
	path, err := v2Path(data)
	if err != nil {
		p.addError("cgroup", err)
		return
	}
	group, failures := readIsolation(path)
	p.Isolation = group
	for _, err := range failures {
		p.addError("cgroup", err)
	}
}

func v2Path(data string) (string, error) {
	for _, line := range strings.Split(data, "\n") {
		if group, ok := strings.CutPrefix(line, "0::"); ok {
			if !strings.HasPrefix(group, "/") || filepath.Clean(group) != group {
				return "", errors.New("invalid unified cgroup path")
			}
			return filepath.Join(cgroupRoot, group), nil
		}
	}
	return "", errors.New("unified cgroup path is unavailable")
}

func boundedFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, counterMax+1))
	if err != nil {
		return "", err
	}
	if len(data) > counterMax {
		return "", errors.New("counter file exceeds size limit")
	}
	return string(data), nil
}

func readIsolation(path string) (*Isolation, []error) {
	fields := new(Isolation)
	var failures []error
	for _, f := range []struct {
		file   string
		target **uint64
	}{
		{"memory.current", &fields.MemoryBytes},
		{"memory.max", &fields.MemoryLimitBytes},
		{"pids.current", &fields.Tasks},
		{"pids.max", &fields.TaskLimit},
	} {
		data, err := boundedFile(filepath.Join(path, f.file))
		if err == nil {
			*f.target, err = optionalCounter(strings.TrimSpace(data))
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			failures = append(failures, fmt.Errorf("%s: %w", f.file, err))
		}
	}
	if data, err := boundedFile(filepath.Join(path, "cpu.stat")); err == nil {
		if err := fields.applyCPU(data); err != nil {
			failures = append(failures, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		failures = append(failures, err)
	}
	if data, err := boundedFile(filepath.Join(path, "cpu.max")); err == nil {
		if err := fields.applyQuota(data); err != nil {
			failures = append(failures, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		failures = append(failures, err)
	}
	if *fields == (Isolation{}) {
		return nil, failures
	}
	return fields, failures
}

func optionalCounter(value string) (*uint64, error) {
	if value == "max" {
		return nil, nil
	}
	count, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return nil, err
	}
	return &count, nil
}

func (f *Isolation) applyQuota(data string) error {
	values := strings.Fields(data)
	if len(values) != 2 {
		return errors.New("cpu.max requires quota and period")
	}
	quota, err := optionalCounter(values[0])
	if err != nil {
		return fmt.Errorf("cpu.max quota: %w", err)
	}
	period, err := optionalCounter(values[1])
	if err != nil || period == nil || *period == 0 {
		return errors.New("cpu.max has an invalid period")
	}
	f.CPUQuotaMicros = quota
	f.CPUPeriodMicros = period
	return nil
}

func (f *Isolation) applyCPU(data string) error {
	known := map[string]**uint64{
		"usage_usec":     &f.CPUUsageMicros,
		"user_usec":      &f.CPUUserMicros,
		"system_usec":    &f.CPUSystemMicros,
		"nr_periods":     &f.CPUPeriods,
		"nr_throttled":   &f.CPUThrottledPeriods,
		"throttled_usec": &f.CPUThrottledMicros,
	}
	var errs []error
	for _, line := range strings.Split(data, "\n") {
		values := strings.Fields(line)
		if len(values) == 0 || known[values[0]] == nil {
			continue
		}
		if len(values) != 2 {
			errs = append(errs, fmt.Errorf("cpu.stat %s is malformed", values[0]))
			continue
		}
		count, err := optionalCounter(values[1])
		if err != nil || count == nil {
			errs = append(errs, fmt.Errorf("cpu.stat %s is not a counter", values[0]))
			continue
		}
		*known[values[0]] = count
	}
	return errors.Join(errs...)
}
