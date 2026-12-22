package simruntime

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	// Trimmed output of "xcrun simctl runtime list -j" from a Mac that has two
	// copies of iOS 27.1.
	runtimesJSON = `{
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

func TestFindMissing(t *testing.T) {
	list := func(ctx context.Context) ([]byte, error) { return []byte(runtimesJSON), nil }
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
			missing, err := findMissing(t.Context(), testCase.want, list)
			require.NoError(t, err)
			require.ElementsMatch(t, testCase.missing, missing)
		})
	}
}

func TestWaitUntilReady_RuntimeInstalledLater_WaitsForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		list := func(ctx context.Context) ([]byte, error) {
			switch elapsed := time.Since(start); {
			case elapsed < 1*time.Minute:
				return nil, errors.New("simctl is not available yet")
			case elapsed < 2*time.Minute:
				return []byte("{}"), nil
			default:
				return []byte(runtimesJSON), nil
			}
		}
		require.NoError(t, waitUntilReady(t.Context(), []string{"iOS 27.3 (24C64)"}, list))
		require.Equal(t, 2*time.Minute, time.Since(start))
	})
}

func TestWaitUntilReady_ContextCanceled_ReturnsError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1*time.Hour)
		defer cancel()
		list := func(ctx context.Context) ([]byte, error) { return []byte("{}"), nil }
		err := waitUntilReady(ctx, []string{"iOS 27.3 (24C64)"}, list)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
