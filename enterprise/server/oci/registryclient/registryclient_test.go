package registryclient_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/registryclient"
	"github.com/buildbuddy-io/buildbuddy/server/http/httpclient"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/stretchr/testify/require"
)

func TestRemoteRegistryErrorPreservesHTTPStatusAndRegistryMessage(t *testing.T) {
	err := registryclient.RemoteRegistryError(&transport.Error{
		StatusCode: http.StatusUnauthorized,
		Errors: []transport.Diagnostic{{
			Code:    transport.UnauthorizedErrorCode,
			Message: "authentication required",
		}},
	}, "could not fetch manifest metadata from remote registry")

	require.True(t, status.IsUnauthenticatedError(err), "error: %s", err)
	msg := status.Message(err)
	require.Contains(t, msg, "HTTP status 401")
	require.Contains(t, msg, "UNAUTHORIZED: authentication required")
}

// testHTTPClient returns an httpclient-package client that is allowed to reach test servers on loopback.
func testHTTPClient(t *testing.T) *http.Client {
	flags.Set(t, "executor.container_registry_allowed_private_ips", []string{"127.0.0.0/8", "::1/128"})
	allowedPrivateIPs, err := registryclient.ParseAllowedPrivateIPs()
	require.NoError(t, err)
	return httpclient.New(allowedPrivateIPs, "test")
}

// TestBlobHeadFallbackTransport exercises NewBlobHeadFallbackTransport directly against servers
// that mimic public.ecr.aws: blob HEADs fail, and blob GETs redirect to a CDN on another host.
// httptest servers listen on 127.0.0.1, so that host is allowlisted for the fallback.
func TestBlobHeadFallbackTransport(t *testing.T) {
	flags.Set(t, "ocifetcher.blob_head_fallback_registries", []string{"127.0.0.1"})

	t.Run("FollowsRedirectsAndStripsAuthorization", func(t *testing.T) {
		const blobSize = 1234
		var cdnAuth, cdnRange string
		cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cdnAuth = r.Header.Get("Authorization")
			cdnRange = r.Header.Get("Range")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", blobSize))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0})
		}))
		defer cdn.Close()
		// Redirect via a different hostname so the client treats it as a cross-host
		// redirect and strips Authorization, as for a real registry-to-CDN redirect.
		cdnURL, err := url.Parse(cdn.URL)
		require.NoError(t, err)
		redirectTarget := "http://localhost:" + cdnURL.Port() + "/blob"

		var headCount, getCount int
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				headCount++
				w.WriteHeader(http.StatusUnauthorized)
			case http.MethodGet:
				getCount++
				http.Redirect(w, r, redirectTarget, http.StatusFound)
			}
		}))
		defer registry.Close()

		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
		req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer registry-token")
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, int64(blobSize), resp.ContentLength)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Empty(t, body, "synthesized HEAD response should have no body")
		require.Equal(t, 1, headCount)
		require.Equal(t, 1, getCount)
		require.Equal(t, "bytes=0-0", cdnRange)
		require.Empty(t, cdnAuth, "Authorization header should not be forwarded on a cross-host redirect")
	})

	t.Run("StripsContentEncodingFromSynthesizedResponse", func(t *testing.T) {
		const blobSize = 42
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			// A CDN in front of the ranged GET may report Content-Encoding for the
			// (single-byte) body it's serving; that shouldn't leak into the synthesized HEAD.
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", blobSize))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0})
		}))
		defer registry.Close()

		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
		req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, int64(blobSize), resp.ContentLength)
		require.Empty(t, resp.Header.Get("Content-Encoding"))
	})

	t.Run("MirroredRegistryGetsFallbackViaMirror", func(t *testing.T) {
		// Only the original registry host is allowlisted; the mirror host is not.
		flags.Set(t, "ocifetcher.blob_head_fallback_registries", []string{"localhost"})

		const blobSize = 1234
		var mirrorHeads, mirrorGets int
		mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				mirrorHeads++
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mirrorGets++
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", blobSize))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0})
		}))
		defer mirror.Close()

		var originHeads, originGets int
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				originHeads++
			} else {
				originGets++
			}
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer origin.Close()
		originURL, err := url.Parse(origin.URL)
		require.NoError(t, err)
		originHost := "localhost:" + originURL.Port()

		// Wire the transports the way getRemoteOpts does: the mirror transport inside the
		// client, the fallback transport outside.
		client := testHTTPClient(t)
		client.Transport = registryclient.NewMirrorTransport(client.Transport, []interfaces.MirrorConfig{{
			OriginalURL: "http://" + originHost,
			MirrorURL:   mirror.URL,
		}})
		tr := registryclient.NewBlobHeadFallbackTransport(client)

		req, err := http.NewRequest(http.MethodHead, "http://"+originHost+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, int64(blobSize), resp.ContentLength)
		// The HEAD went to the mirror, then to the origin via the mirror transport's own
		// fallback; the ranged GET was rewritten to the mirror and served there.
		require.Equal(t, 1, mirrorHeads)
		require.Equal(t, 1, mirrorGets)
		require.Equal(t, 1, originHeads)
		require.Equal(t, 0, originGets)
	})

	t.Run("FallsBackForAllHeadRejectionStatuses", func(t *testing.T) {
		for _, rejectionStatus := range []int{
			http.StatusUnauthorized,
			http.StatusMethodNotAllowed,
		} {
			t.Run(fmt.Sprint(rejectionStatus), func(t *testing.T) {
				const blobSize = 999
				registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodHead {
						w.WriteHeader(rejectionStatus)
						return
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", blobSize))
					w.Header().Set("Content-Length", "1")
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write([]byte{0})
				}))
				defer registry.Close()

				tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
				req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
				require.NoError(t, err)
				resp, err := tr.RoundTrip(req)
				require.NoError(t, err)
				defer resp.Body.Close()

				require.Equal(t, http.StatusOK, resp.StatusCode)
				require.Equal(t, int64(blobSize), resp.ContentLength)
			})
		}
	})

	t.Run("ReturnsOriginalResponseWhenFallbackFails", func(t *testing.T) {
		var headCount, getCount int
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				headCount++
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			getCount++
			w.WriteHeader(http.StatusNotFound)
		}))
		defer registry.Close()

		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
		req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "original HEAD failure should be preserved")
		require.Equal(t, 1, headCount)
		require.Equal(t, 1, getCount, "fallback GET should have been attempted")
	})

	t.Run("ReturnsOriginalResponseOnUnknownLengthContentRange", func(t *testing.T) {
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			// RFC 9110 permits reporting an unknown complete length.
			w.Header().Set("Content-Range", "bytes 0-0/*")
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0})
		}))
		defer registry.Close()

		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
		req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "unknown blob size should preserve the original HEAD failure")
	})

	t.Run("NoFallbackForNonAllowlistedHosts", func(t *testing.T) {
		var getCount int
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				getCount++
			}
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer registry.Close()

		// Reach the server as "localhost", which is not on the fallback allowlist here.
		registryURL, err := url.Parse(registry.URL)
		require.NoError(t, err)
		req, err := http.NewRequest(http.MethodHead, "http://localhost:"+registryURL.Port()+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()

		require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		require.Equal(t, 0, getCount, "non-allowlisted hosts should not fall back to GET")
	})

	t.Run("NoFallbackForOtherStatusesOrNonBlobPaths", func(t *testing.T) {
		var getCount int
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				getCount++
			}
			switch {
			case strings.Contains(r.URL.Path, "/manifests/"):
				w.WriteHeader(http.StatusUnauthorized)
			case strings.HasSuffix(r.URL.Path, "ratelimited"):
				w.WriteHeader(http.StatusTooManyRequests)
			case strings.HasSuffix(r.URL.Path, "forbidden"):
				w.WriteHeader(http.StatusForbidden)
			default:
				w.Header().Set("Content-Length", "42")
				w.WriteHeader(http.StatusOK)
			}
		}))
		defer registry.Close()

		tr := registryclient.NewBlobHeadFallbackTransport(testHTTPClient(t))

		// Successful blob HEAD: no fallback needed.
		req, err := http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:abc", nil)
		require.NoError(t, err)
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, int64(42), resp.ContentLength)

		// Blob HEAD 429: no fallback, so no additional load on an already-throttling registry.
		req, err = http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:ratelimited", nil)
		require.NoError(t, err)
		resp, err = tr.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusTooManyRequests, resp.StatusCode, "429 blob HEAD failures should not fall back to GET")

		// Blob HEAD 403: treated as a genuine authorization denial, no fallback.
		req, err = http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/blobs/sha256:forbidden", nil)
		require.NoError(t, err)
		resp, err = tr.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusForbidden, resp.StatusCode, "403 blob HEAD failures should not fall back to GET")

		// Manifest HEAD failing with 401: only blob endpoints fall back.
		req, err = http.NewRequest(http.MethodHead, registry.URL+"/v2/test-image/manifests/latest", nil)
		require.NoError(t, err)
		resp, err = tr.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "manifest HEAD failures should not fall back to GET")

		require.Equal(t, 0, getCount)
	})
}
