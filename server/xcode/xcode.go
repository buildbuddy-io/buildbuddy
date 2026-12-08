//go:build !darwin

package xcode

import "context"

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
