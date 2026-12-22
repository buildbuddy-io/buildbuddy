//go:build darwin && !ios

package xcode

/*
#cgo LDFLAGS: -framework CoreServices
#import <CoreServices/CoreServices.h>
#include <limits.h>
*/
import "C"

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/groob/plist"
)

const (
	xcodeBundleID          = "com.apple.dt.Xcode"
	versionPlistPath       = "Contents/version.plist"
	developerDirectoryPath = "Contents/Developer"
	defaultXcodeVersion    = "default-xcode-version"

	simulatorRuntimePollInterval = 10 * time.Second
	simulatorRuntimeListTimeout  = 1 * time.Minute
)

var (
	// Map from simctl platform identifier => platform name used in the
	// executor.xcode_simulator_runtimes flag, e.g. "iOS" in "iOS 27.0".
	simulatorPlatformNames = map[string]string{
		"com.apple.platform.appletvsimulator": "tvOS",
		"com.apple.platform.iphonesimulator":  "iOS",
		"com.apple.platform.watchsimulator":   "watchOS",
		"com.apple.platform.xrsimulator":      "visionOS",
	}
)

var desiredXcodeVersions = flag.Slice("executor.desired_xcode_versions", []string{}, "List of Xcode versions desired on the host system. If any of the provided Xcode versions cannot be found on the host, the executor will log a warning message.")

type xcodeLocator struct {
	// Map from Xcode version string (e.g. "16" or "16.0.0.16A242") to an
	// xcodeVersion containing information about that Xcode installation. Note
	// that a single xcodeVersion will appear multiple times in this map, once
	// for each degree of version specificity. For example, Xcode version
	// "16.0.0" will appear under the following keys: "16", "16.0", "16.0.0",
	// and "16.0.0.16A242" (16A242 is the build number). This is done so that
	// the client may target it via just the major version number, or a more
	// specific version if desired.
	versions map[string]*xcodeVersion

	querySDKRoot func(developerDir, sdk string) (string, error)
	sdkRoots     sync.Map // sdkRootKey -> *sdkRootEntry
}

type sdkRootKey struct {
	developerDir string
	sdk          string
}

type sdkRootEntry struct {
	done chan struct{}
	path string
}

type xcodeVersion struct {
	// The specific version of Xcode (e.g. "16.0.0.16A242")
	version          string
	developerDirPath string

	// This map contains all of the Xcode SDKs that are installed and available
	// for this version of Xcode. The keys are the SDK versions, and the values
	// are the filesystem path of this SDKs developer directory. Like the
	// xcodeLocator.versions map above, SDKs can appear in this map multiple
	// times under different levels of version specifity, for example this map
	// can contain keys: "iPhoneSimulator" and "iPhoneSimulator18.2" pointing
	// to the same underlying SDK.
	sdks map[string]string
}

// The interesting bits to pull from Xcode's version plist.
type xcodePlist struct {
	CFBundleShortVersionString string `plist:"CFBundleShortVersionString"`
	ProductBuildVersion        string `plist:"ProductBuildVersion"`
}

// simulatorRuntime is an entry in the output of "simctl runtime list -j".
type simulatorRuntime struct {
	PlatformIdentifier string `json:"platformIdentifier"`
	Version            string `json:"version"`
	Build              string `json:"build"`
	State              string `json:"state"`
}

func NewXcodeLocator() *xcodeLocator {
	xl := &xcodeLocator{querySDKRoot: xcrunSDKRoot}
	xl.locate()
	xl.verify()
	return xl
}

// Checks the list of desired xcode versions, logging a warning if any of them
// are not present on the host system.
func (x *xcodeLocator) verify() {
	for _, version := range *desiredXcodeVersions {
		if _, ok := x.versions[version]; !ok {
			alert.UnexpectedEvent("xcode version missing", "Failed to locate desired Xcode version %s", version)
		}
	}
}

func (x *xcodeLocator) Versions() []string {
	xcodes := map[string]struct{}{}
	for _, xcode := range x.versions {
		if xcode.version == defaultXcodeVersion {
			continue
		}
		xcodes[xcode.version] = struct{}{}
	}
	return slices.Sorted(maps.Keys(xcodes))
}

// Finds the Xcode that matches the given Xcode version.
// Returns the developer directory for that Xcode and the SDK root for the given SDK.
// An empty SDK selector returns only the developer directory.
func (x *xcodeLocator) PathsForVersionAndSDK(ctx context.Context, xcodeVersion, sdk string, sdkRootOverridden bool) (string, string, error) {
	if xcodeVersion == "" {
		xcodeVersion = defaultXcodeVersion
	}

	xv, ok := x.versions[xcodeVersion]
	if !ok {
		var err error
		if xcodeVersion == defaultXcodeVersion {
			err = status.FailedPreconditionErrorf("Default Xcode version not set on remote executor and xcode-select set to an invalid path. Available Xcode versions are %s", versionsString(x.versions))
		} else {
			err = status.FailedPreconditionErrorf("Xcode version %s not installed on remote executor. Available Xcode versions are %s", xcodeVersion, versionsString(x.versions))
		}
		return "", "", err
	}
	if sdk == "" {
		return xv.developerDirPath, "", nil
	}
	discoveredPath, ok := xv.sdks[sdk]
	if !ok {
		return "", "", status.FailedPreconditionErrorf("SDK %s not available for Xcode %s. Available SDKs are %s", sdk, xcodeVersion, sdksString(xv.sdks))
	}
	if sdkRootOverridden {
		return xv.developerDirPath, "", nil
	}
	sdkRoot, err := x.sdkRoot(ctx, xv.developerDirPath, sdk, filepath.Join(xv.developerDirPath, discoveredPath))
	if err != nil {
		return "", "", err
	}
	return xv.developerDirPath, sdkRoot, nil
}

func (x *xcodeLocator) sdkRoot(ctx context.Context, developerDir, sdk, discoveredPath string) (string, error) {
	if ctx.Err() != nil {
		return "", status.FromContextError(ctx)
	}
	key := sdkRootKey{developerDir: developerDir, sdk: sdk}
	value, ok := x.sdkRoots.Load(key)
	if !ok {
		start := &sdkRootEntry{done: make(chan struct{})}
		var loaded bool
		value, loaded = x.sdkRoots.LoadOrStore(key, start)
		if !loaded {
			// A shared query has its own deadline; canceling one action
			// should not cancel other actions waiting on the same lookup.
			go x.queryAndCacheSDKRoot(start, key, discoveredPath)
		}
	}
	entry := value.(*sdkRootEntry)
	select {
	case <-entry.done:
		return entry.path, nil
	case <-ctx.Done():
		return "", status.FromContextError(ctx)
	}
}

func (x *xcodeLocator) queryAndCacheSDKRoot(entry *sdkRootEntry, key sdkRootKey, discoveredPath string) {
	defer close(entry.done)
	path, err := x.querySDKRoot(key.developerDir, strings.ToLower(key.sdk))
	if err == nil && (path == discoveredPath || sameSDKDirectory(path, discoveredPath)) {
		entry.path = path
		return
	}
	if err == nil {
		err = fmt.Errorf("xcrun chose a different SDK at %q", path)
	}
	// Like SDK discovery, keep the result for the life of the executor.
	// A failed spelling lookup must not reject an SDK that discovery found.
	entry.path = discoveredPath
	log.Warningf("Could not match xcrun path for SDK %q under %q; keeping %q: %s", key.sdk, key.developerDir, discoveredPath, err)
}

func sameSDKDirectory(a, b string) bool {
	aInfo, err := os.Stat(a)
	if err != nil || !aInfo.IsDir() {
		return false
	}
	bInfo, err := os.Stat(b)
	return err == nil && os.SameFile(aInfo, bInfo)
}

func xcrunSDKRoot(developerDir, sdk string) (string, error) {
	// Bazel 8 and later query xcrun by platform name. Use the same lookup
	// rather than assuming the discovered basename matches its spelling.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/xcrun", "--sdk", sdk, "--show-sdk-path")
	cmd.Env = []string{"DEVELOPER_DIR=" + developerDir}
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return "", ctx.Err()
		}
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", err
	}
	path := strings.TrimSpace(string(out))
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("xcrun did not return an absolute SDK path")
	}
	return path, nil
}

// Locates all Xcode versions installed on the host machine.
// Very losely based on https://github.com/bazelbuild/bazel/blob/master/tools/osx/xcode_locator.m
func (x *xcodeLocator) locate() {
	x.versions = versionMap(applicationPaths(xcodeBundleID), xcodeSelectDeveloperDir())
}

func applicationPaths(bundleID string) []string {
	cfBundleID := stringToCFString(bundleID)
	defer C.CFRelease(C.CFTypeRef(cfBundleID))

	urls := C.LSCopyApplicationURLsForBundleIdentifier(cfBundleID, nil)
	if urls == 0 {
		return nil
	}
	defer C.CFRelease(C.CFTypeRef(urls))

	// Copy each filesystem path into Go memory while its URL is still alive.
	n := C.CFArrayGetCount(urls)
	paths := make([]string, 0, n)
	var path [C.PATH_MAX]C.UInt8
	for i := range n {
		url := C.CFURLRef(uintptr(C.CFArrayGetValueAtIndex(urls, i)))
		if C.CFURLGetFileSystemRepresentation(url, 1, &path[0], C.CFIndex(len(path))) == 0 {
			log.Warningf("Could not get filesystem path for application URL %d for %s", i, bundleID)
			continue
		}
		paths = append(paths, C.GoString((*C.char)(unsafe.Pointer(&path[0]))))
	}
	return paths
}

func versionMap(paths []string, defaultDeveloperDir string) map[string]*xcodeVersion {
	versionMap := make(map[string]*xcodeVersion)
	var defaultInfo fs.FileInfo
	if defaultDeveloperDir != "" {
		defaultInfo, _ = os.Stat(defaultDeveloperDir)
	}

	addBundle := func(path string, selectedFallback bool) {
		xcodePlist, err := xcodePlistForPath(filepath.Join(path, versionPlistPath))
		if err != nil {
			log.Warningf("Error reading plist for Xcode: %s", err.Error())
			return
		}
		developerDirPath := filepath.Join(path, developerDirectoryPath)
		info, err := os.Stat(developerDirPath)
		if err != nil || !info.IsDir() {
			log.Warningf("Skipping Xcode bundle without a developer directory: %s", path)
			return
		}
		sdks := installedSDKs(developerDirPath, "Platforms/*.platform/Developer/SDKs/*.sdk")
		log.Infof("Found Xcode version %s (%s) at path %s", xcodePlist.CFBundleShortVersionString, xcodePlist.ProductBuildVersion, path)
		versions := expandXcodeVersions(xcodePlist.CFBundleShortVersionString, xcodePlist.ProductBuildVersion)
		mostPreciseVersion := versions[len(versions)-1]
		xv := &xcodeVersion{
			version:          mostPreciseVersion,
			developerDirPath: developerDirPath,
			sdks:             sdks,
		}
		for _, version := range versions {
			existingXcode, ok := versionMap[version]
			// An unregistered default should not shadow a registered
			// copy of the same build in an explicit version lookup.
			if ok && (mostPreciseVersion < existingXcode.version ||
				(selectedFallback && mostPreciseVersion == existingXcode.version)) {
				continue
			}
			log.Debugf("Mapped Xcode Version %s=>%s with SDKs %+v", version, developerDirPath, sdks)
			versionMap[version] = xv
		}
		// A selected path can refer to the same installation through a symlink.
		if defaultDeveloperDir == developerDirPath ||
			(versionMap[defaultXcodeVersion] == nil && defaultInfo != nil && os.SameFile(defaultInfo, info)) {
			versionMap[defaultXcodeVersion] = xv
		}
	}
	for _, path := range paths {
		addBundle(path, false)
	}
	// A manually installed Xcode can be selected before Launch Services lists it.
	if versionMap[defaultXcodeVersion] == nil && defaultInfo != nil && defaultInfo.IsDir() {
		if bundle, ok := strings.CutSuffix(defaultDeveloperDir, "/"+developerDirectoryPath); ok && filepath.IsAbs(bundle) {
			addBundle(bundle, true)
		}
	}

	if len(versionMap) == 0 {
		log.Warningf("Could not find any installed Xcode apps")
	} else if xv, ok := versionMap[defaultXcodeVersion]; ok {
		log.Infof("xcode-select set to Xcode version %s", xv.version)
		return versionMap
	}

	// If we are here then defaultDeveloperDir is not a valid Xcode path
	if defaultDeveloperDir == "/Library/Developer/CommandLineTools" {
		version := commandLineToolsVersionString()
		log.Infof("xcode-select set to Command Line Tools (%s)", version)
		if xv := commandLineToolsVersion(defaultDeveloperDir); xv != nil {
			versionMap[defaultXcodeVersion] = xv
		}
	} else if defaultDeveloperDir != "" {
		log.Warningf("xcode-select set to an invalid Xcode path: %s", defaultDeveloperDir)
	}

	return versionMap
}

func xcodePlistForPath(path string) (*xcodePlist, error) {
	var xcodePlist xcodePlist
	versionFileReader, err := os.Open(path)
	if err != nil {
		return nil, status.InternalErrorf("Failed to open %s: %s", path, err.Error())
	}
	defer versionFileReader.Close()
	if err := plist.NewXMLDecoder(versionFileReader).Decode(&xcodePlist); err != nil {
		return nil, status.InternalErrorf("Failed to decode %s: %s", path, err.Error())
	}
	return &xcodePlist, nil
}

func commandLineToolsVersion(developerDir string) *xcodeVersion {
	if info, err := os.Stat(developerDir); err != nil || !info.IsDir() {
		log.Warningf("Command Line Tools developer directory is missing: %s", developerDir)
		return nil
	}
	return &xcodeVersion{
		version:          defaultXcodeVersion,
		developerDirPath: developerDir,
		sdks:             installedSDKs(developerDir, "SDKs/*.sdk"),
	}
}

func installedSDKs(developerDir, pattern string) map[string]string {
	developerFS := os.DirFS(developerDir)
	sdkPaths, err := fs.Glob(developerFS, pattern)
	if err != nil {
		log.Warningf("Error reading SDKs from %s: %s", developerDir, err.Error())
		return nil
	}
	sdks := make(map[string]string)
	for _, sdkPath := range sdkPaths {
		// Stat follows the aliases Xcode ships, such as MacOSX.sdk.
		if info, err := fs.Stat(developerFS, sdkPath); err == nil && info.IsDir() {
			sdks[strings.TrimSuffix(filepath.Base(sdkPath), ".sdk")] = sdkPath
		}
	}
	return sdks
}

// Returns the version of the Xcode Command Line Tools, or "unknown" if it
// can't be determined.
func commandLineToolsVersionString() string {
	out, err := exec.Command("pkgutil", "--pkg-info=com.apple.pkg.CLTools_Executables").Output()
	if err != nil {
		log.Warningf("Error determining Xcode Command Line Tools version: %s", err.Error())
		return "unknown"
	}
	s := bufio.NewScanner(bytes.NewReader(out))
	for s.Scan() {
		line := s.Text()
		field, value, _ := strings.Cut(line, " ")
		if strings.Contains(field, "version:") {
			version, _, _ := strings.Cut(strings.TrimLeft(value, " "), " ")
			return version
		}
	}
	log.Warning("Error determining Xcode Command Line Tools version: 'version:' field not found in pkgutil output")
	return "unknown"
}

// Returns the active developer directory according to xcode-select, or the
// empty string if xcode-select failed to run.
func xcodeSelectDeveloperDir() string {
	out, err := exec.Command("xcode-select", "-p").Output()
	if err != nil {
		log.Warningf("Error calling xcode-select: %s", err.Error())
		return ""
	}
	return strings.TrimSpace(string(out))
}

// Expands a single Xcode version into all component combinations in order of increasing precision.
// i.e. 12.5 => 12, 12.5, 12.5.0, 12.5.0.abc123
func expandXcodeVersions(xcodeVersion string, productVersion string) []string {
	versions := make([]string, 0)

	components := strings.Split(xcodeVersion, ".")
	for len(components) < 3 {
		components = append(components, "0")
	}

	versions = append(versions, components[0])
	versions = append(versions, components[0]+"."+components[1])
	versions = append(versions, components[0]+"."+components[1]+"."+components[2])
	versions = append(versions, components[0]+"."+components[1]+"."+components[2]+"."+productVersion)

	return versions
}

// Converts a go string into a CFStringRef.
func stringToCFString(gostr string) C.CFStringRef {
	cstr := C.CString(gostr)
	defer C.free(unsafe.Pointer(cstr))

	return C.CFStringCreateWithCString(0, cstr, C.kCFStringEncodingUTF8)
}

func sdksString(sdks map[string]string) string {
	availableSDKs := make([]string, 0, len(sdks))
	for sdk := range sdks {
		availableSDKs = append(availableSDKs, sdk)
	}
	sort.Strings(availableSDKs)
	return strings.Join(availableSDKs, ", ")
}

func versionsString(versions map[string]*xcodeVersion) string {
	availableVersions := make([]string, 0, len(versions))
	for version := range versions {
		if version == defaultXcodeVersion {
			continue
		}
		availableVersions = append(availableVersions, version)
	}
	sort.Strings(availableVersions)
	return strings.Join(availableVersions, ", ")
}

// WaitForSimulatorRuntimes waits until simctl reports that the given runtimes
// are all ready, or until ctx is done. Runtimes are formatted like
// "iOS 27.0 (24A434)", where the build number is optional.
func WaitForSimulatorRuntimes(ctx context.Context, want []string) error {
	return waitForSimulatorRuntimes(ctx, want, listSimulatorRuntimes)
}

func waitForSimulatorRuntimes(ctx context.Context, want []string, list func(ctx context.Context) ([]byte, error)) error {
	// Avoid running simctl if no runtimes are configured.
	if len(want) == 0 {
		return nil
	}
	for {
		missing, err := findMissingSimulatorRuntimes(ctx, want, list)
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
		case <-time.After(simulatorRuntimePollInterval):
		}
	}
}

// findMissingSimulatorRuntimes returns the runtimes in want that are not
// installed and ready.
func findMissingSimulatorRuntimes(ctx context.Context, want []string, list func(ctx context.Context) ([]byte, error)) ([]string, error) {
	out, err := list(ctx)
	if err != nil {
		return nil, fmt.Errorf("list simulator runtimes: %w", err)
	}
	var installed map[string]simulatorRuntime
	if err := json.Unmarshal(out, &installed); err != nil {
		return nil, fmt.Errorf("parse simulator runtimes: %w", err)
	}
	// Filter the installed runtimes to the ones that are actually usable (in
	// state "Ready").
	var ready []string
	for _, r := range installed {
		if r.State != "Ready" {
			continue
		}
		name := simulatorPlatformNames[r.PlatformIdentifier] + " " + r.Version
		ready = append(ready, name, name+" ("+r.Build+")")
	}
	return slices.DeleteFunc(slices.Clone(want), func(w string) bool {
		return slices.Contains(ready, w)
	}), nil
}

func listSimulatorRuntimes(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, simulatorRuntimeListTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/xcrun", "simctl", "runtime", "list", "-j")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.WaitDelay = 1 * time.Second
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}
