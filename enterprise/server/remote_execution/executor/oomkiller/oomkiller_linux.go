//go:build linux && !android

package oomkiller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/cgroup"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
)

// NewMemoryMonitor returns the default executor memory monitor. cgroupPath is
// the executor's starting cgroup path relative to the cgroupfs root. The
// monitor measures the cgroup's memory usage against its effective memory
// limit. If cgroup-based accounting is unavailable (cgroup v1, the real
// cgroup v2 root, no memory controller, or no memory limit), the monitor
// measures system memory usage instead, since the executor is then bounded by
// system memory.
func NewMemoryMonitor(cgroupPath string) (MemoryMonitor, error) {
	if cgroupPath == "" {
		// The executor is at the cgroupfs root. Under a cgroup namespace
		// (e.g. when the executor runs in a container), the root directory is
		// really a non-root cgroup on the host and can be monitored like any
		// other cgroup. The real cgroup v2 root (and cgroup v1) has no
		// memory.current file, and system memory is the right measurement.
		if _, err := os.Stat(filepath.Join(cgroup.RootPath, "memory.current")); err != nil {
			if !os.IsNotExist(err) {
				return nil, err
			}
			log.Infof("Executor is in the root cgroup; the OOM killer will measure system memory usage.")
			return newSystemMemoryMonitor()
		}
	}
	dir := filepath.Join(cgroup.RootPath, cgroupPath)
	controllers, err := cgroup.EnabledControllers(dir)
	if err != nil {
		return nil, fmt.Errorf("read enabled controllers for %q: %w", dir, err)
	}
	if !controllers["memory"] {
		log.Infof("Executor cgroup does not have the memory controller enabled; the OOM killer will measure system memory usage.")
		return newSystemMemoryMonitor()
	}
	limitCgroupPath, limitBytes, err := cgroup.ReadEffectiveMemoryLimit(dir)
	if err != nil {
		return nil, fmt.Errorf("read cgroup memory limit: %w", err)
	}
	if limitBytes == nil {
		log.Infof("Executor cgroup has no memory limit; the OOM killer will measure system memory usage.")
		return newSystemMemoryMonitor()
	}
	log.Infof("Executor OOM killer is measuring memory usage of cgroup %q with effective memory limit %d bytes", limitCgroupPath, *limitBytes)
	return &cgroupMemoryMonitor{
		dir:        limitCgroupPath,
		limitBytes: *limitBytes,
	}, nil
}

// cgroupMemoryMonitor measures executor memory usage from a cgroup.
type cgroupMemoryMonitor struct {
	// dir is the absolute cgroupfs directory of the monitored cgroup.
	dir string
	// limitBytes is the effective memory limit of the monitored cgroup.
	limitBytes int64
}

func (m *cgroupMemoryMonitor) Snapshot(_ context.Context) (*MemorySnapshot, error) {
	usedBytes, err := cgroup.ComputeUnreclaimableMemoryBytes(m.dir)
	if err != nil {
		return nil, fmt.Errorf("read executor cgroup memory: %w", err)
	}
	return &MemorySnapshot{
		UsedBytes:      usedBytes,
		LimitBytes:     m.limitBytes,
		AvailableBytes: max(int64(0), m.limitBytes-usedBytes),
	}, nil
}
