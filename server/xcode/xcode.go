//go:build !darwin

package xcode

import (
	"context"
	"errors"
)

type xcodeLocator struct {
}

func NewXcodeLocator() *xcodeLocator {
	return &xcodeLocator{}
}

func (x *xcodeLocator) Versions() []string {
	return []string{}
}

func (x *xcodeLocator) DeveloperDirForVersion(version string) (string, error) {
	return "", nil
}

func (x *xcodeLocator) PathsForVersionAndSDK(ctx context.Context, xcodeVersion, sdk string, sdkRootOverridden bool) (string, string, error) {
	return "", "", nil
}

// WaitForSimulatorRuntimes returns an error if any runtimes are given, because
// simulator runtimes are only available on macOS.
func WaitForSimulatorRuntimes(ctx context.Context, want []string) error {
	if len(want) == 0 {
		return nil
	}
	return errors.New("simulator runtimes are only available on macOS")
}
