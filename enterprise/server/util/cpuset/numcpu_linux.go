//go:build linux && !android

package cpuset

import (
	"fmt"
	"os"
	"strings"

	"github.com/google/cadvisor/utils/sysfs"
	"github.com/google/cadvisor/utils/sysinfo"
)

func GetCPUs() ([]CPUInfo, error) {
	sys := sysfs.NewRealSysFs()
	nodeInfos, _, err := sysinfo.GetNodesInfo(sys)
	if err != nil {
		return nil, err
	}

	cpus := make([]CPUInfo, 0)
	for _, nodeInfo := range nodeInfos {
		for _, coreInfo := range nodeInfo.Cores {
			for _, thread := range coreInfo.Threads {
				// Kernel sibling lists distinguish cores even when hardware IDs repeat.
				path := fmt.Sprintf("/sys/devices/system/cpu/cpu%d/topology/thread_siblings_list", thread)
				data, err := os.ReadFile(path)
				if err != nil {
					return nil, fmt.Errorf("read CPU siblings: %w", err)
				}
				siblings, err := parseCPUs(strings.TrimSpace(string(data)))
				if err != nil {
					return nil, fmt.Errorf("parse CPU %d siblings: %w", thread, err)
				}
				coreID := int(thread)
				for _, sibling := range siblings {
					coreID = min(coreID, sibling.Processor)
				}
				c := CPUInfo{
					Processor: int(thread),
					CoreID:    coreID,
					NumaNode:  int(nodeInfo.Id),
				}
				cpus = append(cpus, c)
			}
		}
	}
	return cpus, nil
}
