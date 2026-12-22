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

const (
	// Trimmed output of "xcrun simctl runtime list -j" from a Mac that has two
	// copies of iOS 27.1.
	simulatorRuntimesJSON = `{
  "6E1C165A-4312-480A-BF21-DEF7637F1162": {
    "build": "24C64",
    "platformIdentifier": "com.apple.platform.iphonesimulator",
    "state": "Ready",
    "version": "27.3"
  },
  "7447EAB7-81CB-4D0C-B2F8-116D7E7113DE": {
    "build": "24A94401",
    "platformIdentifier": "com.apple.platform.iphonesimulator",
    "state": "Unusable",
    "unusableErrorMessage": "Cryptex Mount Preferred",
    "version": "27.1"
  },
  "5583702C-3A23-45E7-AD16-0084030AD0B1": {
    "build": "24A94401",
    "platformIdentifier": "com.apple.platform.iphonesimulator",
    "state": "Ready",
    "version": "27.1"
  },
  "0A2B1C3D-0000-4000-8000-000000000000": {
    "build": "24J360",
    "platformIdentifier": "com.apple.platform.appletvsimulator",
    "state": "Unusable",
    "version": "27.0"
  }
}`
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

func TestFindMissingSimulatorRuntimes(t *testing.T) {
	list := func(ctx context.Context) ([]byte, error) { return []byte(simulatorRuntimesJSON), nil }
	for _, testCase := range []struct {
		name string
		want []string
		// missing is the subset of want that should be reported as missing.
		missing []string
	}{
		{name: "nothing configured"},
		{name: "ready", want: []string{"iOS 27.3 (24C64)"}},
		{name: "ready without a build", want: []string{"iOS 27.3"}},
		{name: "one of two copies is ready", want: []string{"iOS 27.1 (24A94401)"}},
		{name: "not installed", want: []string{"iOS 27.3 (24C64)", "iOS 27.0 (24A434)"}, missing: []string{"iOS 27.0 (24A434)"}},
		{name: "different build", want: []string{"iOS 27.3 (24C99)"}, missing: []string{"iOS 27.3 (24C99)"}},
		{name: "different platform", want: []string{"watchOS 27.3"}, missing: []string{"watchOS 27.3"}},
		{name: "installed but unusable", want: []string{"tvOS 27.0 (24J360)"}, missing: []string{"tvOS 27.0 (24J360)"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			missing, err := findMissingSimulatorRuntimes(t.Context(), testCase.want, list)
			require.NoError(t, err)
			require.ElementsMatch(t, testCase.missing, missing)
		})
	}
}

func TestWaitForSimulatorRuntimes_RuntimeInstalledLater_WaitsForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		list := func(ctx context.Context) ([]byte, error) {
			switch elapsed := time.Since(start); {
			case elapsed < 1*time.Minute:
				return nil, errors.New("simctl is not available yet")
			case elapsed < 2*time.Minute:
				return []byte("{}"), nil
			default:
				return []byte(simulatorRuntimesJSON), nil
			}
		}
		err := waitForSimulatorRuntimes(t.Context(), []string{"iOS 27.3 (24C64)"}, list)
		require.NoError(t, err)
		require.Equal(t, 2*time.Minute, time.Since(start))
	})
}

func TestWaitForSimulatorRuntimes_NoRuntimesConfigured_DoesNotRunSimctl(t *testing.T) {
	list := func(ctx context.Context) ([]byte, error) {
		t.Error("simctl should not have been run")
		return nil, errors.New("simctl is not available")
	}
	err := waitForSimulatorRuntimes(t.Context(), nil, list)
	require.NoError(t, err)
}

func TestWaitForSimulatorRuntimes_ContextCanceled_ReturnsError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1*time.Hour)
		defer cancel()
		list := func(ctx context.Context) ([]byte, error) { return []byte("{}"), nil }
		err := waitForSimulatorRuntimes(ctx, []string{"iOS 27.3 (24C64)"}, list)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
