package observe

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type Process struct {
	At            time.Time  `json:"at"`
	PID           int        `json:"pid"`
	Instance      string     `json:"instance"`
	Goroutines    int        `json:"goroutines"`
	GoHeapBytes   uint64     `json:"go_heap_bytes"`
	GoHeapObjects uint64     `json:"go_heap_objects"`
	GCCycles      uint32     `json:"gc_cycles"`
	Kernel        *Kernel    `json:"kernel,omitempty"`
	Isolation     *Isolation `json:"cgroup_v2,omitempty"`
	ReadErrors    []string   `json:"read_errors,omitempty"`
}

type Kernel struct {
	UserTicks           uint64 `json:"user_ticks"`
	SystemTicks         uint64 `json:"system_ticks"`
	StartTicks          uint64 `json:"start_ticks"`
	RSSBytes            uint64 `json:"rss_bytes"`
	VirtualBytes        uint64 `json:"virtual_bytes"`
	Threads             uint64 `json:"threads"`
	FDs                 int    `json:"fds"`
	VoluntarySwitches   uint64 `json:"voluntary_switches"`
	InvoluntarySwitches uint64 `json:"involuntary_switches"`
	ReadSyscalls        uint64 `json:"read_syscalls"`
	WriteSyscalls       uint64 `json:"write_syscalls"`
	ReadStorageBytes    uint64 `json:"read_storage_bytes"`
	WriteStorageBytes   uint64 `json:"write_storage_bytes"`
}

func Sample(instance string) Process {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	p := Process{
		At: time.Now(), PID: os.Getpid(), Instance: instance,
		Goroutines: runtime.NumGoroutine(), GoHeapBytes: memory.HeapAlloc,
		GoHeapObjects: memory.HeapObjects, GCCycles: memory.NumGC,
	}
	if runtime.GOOS != "linux" {
		p.ReadErrors = []string{"kernel process counters are available on Linux"}
		return p
	}
	p.kernel("/proc/self")
	p.isolation()
	return p
}

func (p *Process) kernel(root string) {
	k := new(Kernel)
	stat, err := os.ReadFile(filepath.Join(root, "stat"))
	if err == nil {
		err = k.readStat(string(stat), uint64(os.Getpagesize()))
	}
	if err != nil {
		p.addError("stat", err)
	} else {
		p.Kernel = k
	}
	if err := readCounters(filepath.Join(root, "status"), map[string]*uint64{
		"voluntary_ctxt_switches":    &k.VoluntarySwitches,
		"nonvoluntary_ctxt_switches": &k.InvoluntarySwitches,
	}); err != nil {
		p.addError("status", err)
	}
	if err := readCounters(filepath.Join(root, "io"), map[string]*uint64{
		"syscr": &k.ReadSyscalls, "syscw": &k.WriteSyscalls,
		"read_bytes": &k.ReadStorageBytes, "write_bytes": &k.WriteStorageBytes,
	}); err != nil {
		p.addError("io", err)
	}
	dir, err := os.Open(filepath.Join(root, "fd"))
	if err == nil {
		var entries []string
		entries, err = dir.Readdirnames(-1)
		if err == nil {
			k.FDs = max(0, len(entries)-1)
		}
		closeErr := dir.Close()
		err = errors.Join(err, closeErr)
	}
	if err != nil {
		p.addError("fd", err)
	}
}

func (p *Process) addError(source string, err error) {
	p.ReadErrors = append(p.ReadErrors, fmt.Sprintf("%s: %v", source, err))
}

func (k *Kernel) readStat(s string, pageSize uint64) error {
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return errors.New("process command field is missing")
	}
	fields := strings.Fields(s[i+1:])
	if len(fields) < 22 {
		return errors.New("process stat is truncated")
	}
	outputs := []struct {
		index int
		label string
		into  *uint64
	}{
		{11, "utime", &k.UserTicks}, {12, "stime", &k.SystemTicks},
		{17, "threads", &k.Threads}, {19, "start time", &k.StartTicks},
		{20, "virtual size", &k.VirtualBytes}, {21, "resident pages", &k.RSSBytes},
	}
	for _, field := range outputs {
		value, err := strconv.ParseUint(fields[field.index], 10, 64)
		if err != nil {
			return fmt.Errorf("%s: %w", field.label, err)
		}
		*field.into = value
	}
	if pageSize == 0 || k.RSSBytes > ^uint64(0)/pageSize {
		return errors.New("invalid resident page count")
	}
	k.RSSBytes *= pageSize
	return nil
}

func readCounters(path string, expected map[string]*uint64) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return decodeCounters(file, expected)
}

func decodeCounters(reader io.Reader, expected map[string]*uint64) error {
	scanner := bufio.NewScanner(reader)
	seen := make(map[string]bool)
	for scanner.Scan() {
		name, tail, ok := strings.Cut(scanner.Text(), ":")
		target := expected[name]
		if !ok || target == nil {
			continue
		}
		fields := strings.Fields(tail)
		if len(fields) == 0 {
			return fmt.Errorf("empty counter %q", name)
		}
		n, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return fmt.Errorf("counter %q: %w", name, err)
		}
		if seen[name] {
			return fmt.Errorf("repeated counter %q", name)
		}
		*target = n
		seen[name] = true
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	for name := range expected {
		if !seen[name] {
			return fmt.Errorf("counter %q is missing", name)
		}
	}
	return nil
}
