// Package simruntime checks which Xcode simulator runtimes are installed on
// this host.
package simruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
)

const (
	pollInterval = 10 * time.Second
	listTimeout  = 1 * time.Minute
)

var (
	platformNames = map[string]string{
		"com.apple.platform.appletvsimulator": "tvOS",
		"com.apple.platform.iphonesimulator":  "iOS",
		"com.apple.platform.watchsimulator":   "watchOS",
		"com.apple.platform.xrsimulator":      "visionOS",
	}
)

// installedRuntime is an entry in the output of "simctl runtime list -j".
type installedRuntime struct {
	PlatformIdentifier string `json:"platformIdentifier"`
	Version            string `json:"version"`
	Build              string `json:"build"`
	State              string `json:"state"`
}

// WaitUntilReady blocks until simctl reports every runtime in want as ready, or
// until ctx is done. Runtimes are formatted like "iOS 27.0 (24A434)", or like
// "iOS 27.0" to accept any build.
func WaitUntilReady(ctx context.Context, want []string) error {
	return waitUntilReady(ctx, want, listRuntimes)
}

func waitUntilReady(ctx context.Context, want []string, list func(ctx context.Context) ([]byte, error)) error {
	for {
		missing, err := findMissing(ctx, want, list)
		if err != nil {
			log.CtxWarningf(ctx, "Could not check simulator runtimes, will retry: %s", err)
		} else if len(missing) == 0 {
			return nil
		} else {
			log.CtxWarningf(ctx, "Waiting for simulator runtimes to be installed and ready: %s", strings.Join(missing, ", "))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// findMissing returns the runtimes in want that are not installed and ready.
func findMissing(ctx context.Context, want []string, list func(ctx context.Context) ([]byte, error)) ([]string, error) {
	out, err := list(ctx)
	if err != nil {
		return nil, fmt.Errorf("list simulator runtimes: %w", err)
	}
	var installed map[string]installedRuntime
	if err := json.Unmarshal(out, &installed); err != nil {
		return nil, fmt.Errorf("parse simulator runtimes: %w", err)
	}
	// Several copies of a runtime can be installed at once. macOS only mounts
	// one of them and lists the others as unusable, so look for any copy that is
	// ready instead of requiring all of them to be.
	var ready []string
	for _, r := range installed {
		if r.State != "Ready" {
			continue
		}
		name := platformNames[r.PlatformIdentifier] + " " + r.Version
		ready = append(ready, name, name+" ("+r.Build+")")
	}
	return slices.DeleteFunc(slices.Clone(want), func(w string) bool {
		return slices.Contains(ready, w)
	}), nil
}

func listRuntimes(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	return exec.CommandContext(ctx, "xcrun", "simctl", "runtime", "list", "-j").Output()
}
