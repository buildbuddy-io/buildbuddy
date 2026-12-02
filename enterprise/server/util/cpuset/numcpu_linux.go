//go:build linux && !android

package cpuset

import (
	"fmt"
	"os"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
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
				coreID := int(thread)
				if data, err := os.ReadFile(path); err == nil {
					siblings, err := parseCPUs(strings.TrimSpace(string(data)))
					if err != nil {
						log.Warningf("Ignoring CPU %d siblings %q: %s", thread, data, err)
					}
					for _, sibling := range siblings {
						coreID = min(coreID, sibling.Processor)
					}
				} else if !os.IsNotExist(err) {
					log.Warningf("Ignoring CPU %d siblings: %s", thread, err)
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
