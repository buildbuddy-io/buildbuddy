//go:build darwin && !ios

package xcode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestXcodeDiscoveryAndSDKLookup(t *testing.T) {
	root := t.TempDir()
	xcode := filepath.Join(root, "Xcode.app")
	developerDir := filepath.Join(xcode, developerDirectoryPath)
	sdkDir := filepath.Join(developerDir, "Platforms/MacOSX.platform/Developer/SDKs")
	versionedSDK := filepath.Join(sdkDir, "MacOSX26.1.sdk")
	alias := filepath.Join(sdkDir, "MacOSX.sdk")
	writeVersionPlist(t, xcode, "26.1", "17B55")
	require.NoError(t, os.MkdirAll(versionedSDK, 0755))
	require.NoError(t, os.Symlink("MacOSX26.1.sdk", alias))
	require.NoError(t, os.Symlink("MacOSX26.0.sdk", filepath.Join(sdkDir, "MacOSX26.sdk")))
	require.NoError(t, os.WriteFile(filepath.Join(sdkDir, "MacOSX26.2.sdk"), nil, 0644))
	otherDir := filepath.Join(sdkDir, "Documentation")
	require.NoError(t, os.Mkdir(otherDir, 0755))
	incomplete := filepath.Join(root, "Incomplete Xcode.app")
	writeVersionPlist(t, incomplete, "26.2", "17C52")

	var queries []string
	xl := &xcodeLocator{
		versions: versionMap([]string{xcode, incomplete}, developerDir),
		querySDKRoot: func(dev, sdk string) (string, error) {
			queries = append(queries, sdk)
			return filepath.Join(dev, "Platforms/MacOSX.platform/Developer/SDKs/MacOSX26.1.sdk"), nil
		},
	}
	require.Equal(t, []string{"26.1.0.17B55"}, xl.Versions())
	dev, rootPath, err := xl.PathsForVersionAndSDK(t.Context(), "26.1", "", false)
	require.NoError(t, err)
	require.Equal(t, developerDir, dev)
	require.Empty(t, rootPath)
	dev, rootPath, err = xl.PathsForVersionAndSDK(t.Context(), "26", "MacOSX", true)
	require.NoError(t, err)
	require.Equal(t, developerDir, dev)
	require.Empty(t, rootPath)
	for _, sdk := range []string{"MacOSX", "MacOSX26.1"} {
		dev, rootPath, err := xl.PathsForVersionAndSDK(t.Context(), "26", sdk, false)
		require.NoError(t, err)
		require.Equal(t, developerDir, dev)
		require.Equal(t, versionedSDK, rootPath)
	}
	for _, sdk := range []string{"MacOSX26", "MacOSX26.2", "Documentation"} {
		_, _, err := xl.PathsForVersionAndSDK(t.Context(), "26", sdk, false)
		require.ErrorContains(t, err, "SDK "+sdk+" not available")
	}
	_, _, err = xl.PathsForVersionAndSDK(t.Context(), "26", "iPhoneOS", true)
	require.ErrorContains(t, err, "SDK iPhoneOS not available")
	require.Equal(t, []string{"macosx", "macosx26.1"}, queries)

	for _, tc := range []struct {
		name string
		path string
		err  error
	}{
		{
			name: "xcrun fails",
			err:  errors.New("SDK lookup failed"),
		},
		{
			name: "xcrun returns an unrelated directory",
			path: otherDir,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				locator := &xcodeLocator{
					versions: xl.versions,
					querySDKRoot: func(string, string) (string, error) {
						calls++
						return tc.path, tc.err
					},
				}
				for range 2 {
					_, rootPath, err := locator.PathsForVersionAndSDK(t.Context(), "26", "MacOSX", false)
					require.NoError(t, err)
					require.Equal(t, alias, rootPath)
					time.Sleep(time.Hour)
				}
				synctest.Wait()
				require.Equal(t, 1, calls, "cache the fallback instead of probing for each action")
			})
		})
	}
}

func TestSDKLookupSharesProbeAndStopsWaitingOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		developerDir := t.TempDir()
		probe, finishProbe := context.WithCancel(t.Context())
		defer finishProbe()
		queries := make(chan struct{}, 2)
		xl := &xcodeLocator{
			versions: map[string]*xcodeVersion{
				defaultXcodeVersion: {
					developerDirPath: developerDir,
					sdks:             map[string]string{"MacOSX": "MacOSX.sdk"},
				},
			},
			querySDKRoot: func(string, string) (string, error) {
				queries <- struct{}{}
				<-probe.Done()
				return filepath.Join(developerDir, "MacOSX.sdk"), nil
			},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lookup := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() {
				_, _, err := xl.PathsForVersionAndSDK(ctx, "", "MacOSX", false)
				done <- err
			}()
			return done
		}
		canceled, live := lookup(ctx), lookup(t.Context())
		synctest.Wait()
		require.Len(t, queries, 1)
		cancel()
		synctest.Wait()
		require.Len(t, canceled, 1, "a canceled action must not wait for the probe")
		require.ErrorContains(t, <-canceled, "context canceled")
		require.Empty(t, live, "a live action should still be waiting for the probe")
		finishProbe()
		require.NoError(t, <-live)
	})
}

func TestXcodeDefaultNotMatchedByLaunchServicesPath(t *testing.T) {
	root := t.TempDir()
	bundle := filepath.Join(root, "Xcode 26.1.app")
	developerDir := filepath.Join(bundle, developerDirectoryPath)
	sdkPath := "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk"
	const iosSDK = "Platforms/iPhoneOS.platform/Developer/SDKs/iPhoneOS.sdk"
	writeVersionPlist(t, bundle, "26.1", "17B55")
	require.NoError(t, os.MkdirAll(filepath.Join(developerDir, sdkPath), 0755))
	querySDKRoot := func(dev, sdk string) (string, error) {
		switch sdk {
		case "macosx":
			return filepath.Join(dev, sdkPath), nil
		case "iphoneos":
			return filepath.Join(dev, iosSDK), nil
		default:
			return "", fmt.Errorf("unexpected SDK selector %q", sdk)
		}
	}

	t.Run("selected through a symlink", func(t *testing.T) {
		alias := filepath.Join(root, "Xcode.app")
		require.NoError(t, os.Symlink(bundle, alias))
		xl := &xcodeLocator{
			versions:     versionMap([]string{bundle}, filepath.Join(alias, developerDirectoryPath)),
			querySDKRoot: querySDKRoot,
		}
		dev, sdkRoot, err := xl.PathsForVersionAndSDK(t.Context(), "", "MacOSX", false)
		require.NoError(t, err)
		require.Equal(t, developerDir, dev)
		require.Equal(t, filepath.Join(developerDir, sdkPath), sdkRoot)
	})
	t.Run("not registered", func(t *testing.T) {
		xl := &xcodeLocator{versions: versionMap(nil, developerDir), querySDKRoot: querySDKRoot}
		dev, sdkRoot, err := xl.PathsForVersionAndSDK(t.Context(), "", "MacOSX", false)
		require.NoError(t, err)
		require.Equal(t, developerDir, dev)
		require.Equal(t, filepath.Join(developerDir, sdkPath), sdkRoot)
	})
	t.Run("selected duplicate does not replace the registered build", func(t *testing.T) {
		require.NoError(t, os.MkdirAll(filepath.Join(developerDir, iosSDK), 0755))
		selectedBundle := filepath.Join(root, "Staged Xcode 26.1.app")
		selectedDir := filepath.Join(selectedBundle, developerDirectoryPath)
		writeVersionPlist(t, selectedBundle, "26.1", "17B55")
		require.NoError(t, os.MkdirAll(filepath.Join(selectedDir, sdkPath), 0755))

		xl := &xcodeLocator{versions: versionMap([]string{bundle}, selectedDir), querySDKRoot: querySDKRoot}
		dev, sdkRoot, err := xl.PathsForVersionAndSDK(t.Context(), "26.1.0.17B55", "iPhoneOS", false)
		require.NoError(t, err)
		require.Equal(t, developerDir, dev)
		require.Equal(t, filepath.Join(developerDir, iosSDK), sdkRoot)
		_, sdkRoot, err = xl.PathsForVersionAndSDK(t.Context(), "26.1.0.17B55", "MacOSX", false)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(developerDir, sdkPath), sdkRoot)
		dev, sdkRoot, err = xl.PathsForVersionAndSDK(t.Context(), "", "MacOSX", false)
		require.NoError(t, err)
		require.Equal(t, selectedDir, dev)
		require.Equal(t, filepath.Join(selectedDir, sdkPath), sdkRoot)
	})
}

func writeVersionPlist(t *testing.T, bundle, version, build string) {
	t.Helper()
	path := filepath.Join(bundle, versionPlistPath)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	contents := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>CFBundleShortVersionString</key><string>%s</string>
<key>ProductBuildVersion</key><string>%s</string>
</dict></plist>`, version, build)
	require.NoError(t, os.WriteFile(path, []byte(contents), 0644))
}

func TestXcodeLocator(t *testing.T) {
	xl := NewXcodeLocator()
	for k, v := range xl.versions {
		t.Run(k, func(t *testing.T) {
			require.False(
				t,
				strings.HasPrefix(v.developerDirPath, "//"),
				fmt.Sprintf("developerDirPath of Xcode version %q should not has '//' prefix: %q", k, v.developerDirPath),
			)
			require.DirExists(t, v.developerDirPath)
		})
	}
}

func TestVersions(t *testing.T) {
	xl := xcodeLocator{}
	require.Empty(t, xl.Versions())

	xcode154Version := "15.4.0.92A424"
	xcode160Version := "16.0.0.16A242"
	xcode164Version := "16.4.0.55A224"
	xcode154 := &xcodeVersion{version: xcode154Version}
	xcode160 := &xcodeVersion{version: xcode160Version}
	xcode164 := &xcodeVersion{version: xcode164Version}
	xl = xcodeLocator{
		versions: map[string]*xcodeVersion{
			"15":            xcode154,
			"15.4":          xcode154,
			"15.4.0":        xcode154,
			xcode154Version: xcode154,
			"16":            xcode164,
			"16.0":          xcode160,
			"16.0.0":        xcode160,
			xcode160Version: xcode160,
			"16.4":          xcode164,
			"16.4.0":        xcode164,
			xcode164Version: xcode164,
		},
	}
	require.Equal(t,
		[]string{xcode154Version, xcode160Version, xcode164Version},
		xl.Versions())
}
