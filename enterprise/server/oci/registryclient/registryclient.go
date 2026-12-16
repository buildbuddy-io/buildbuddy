// Package registryclient makes authenticated requests to remote OCI registries.
package registryclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/buildbuddy-io/buildbuddy/server/http/httpclient"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"

	ofpb "github.com/buildbuddy-io/buildbuddy/proto/oci_fetcher"
	rgpb "github.com/buildbuddy-io/buildbuddy/proto/registry"
	ctrname "github.com/google/go-containerregistry/pkg/name"
	ctr "github.com/google/go-containerregistry/pkg/v1"
)

const (
	pullerLRUMaxEntries = 1000

	// public.ecr.aws rejects all blob HEAD requests with 401; see blobHeadFallbackRegistries.
	ecrPublicRegistry = "public.ecr.aws"
	// A single-byte range keeps the blob HEAD fallback GET cheap while still exposing
	// the full blob size in the response's Content-Range header.
	blobHeadFallbackRange = "bytes=0-0"
	// How much of a fallback response body to drain for connection reuse before closing.
	blobHeadFallbackDrainLimit = 1024
)

var (
	mirrors           = flag.Slice("executor.container_registry_mirrors", []interfaces.MirrorConfig{}, "")
	allowedPrivateIPs = flag.Slice("executor.container_registry_allowed_private_ips", []string{}, "Allowed private IP ranges for container registries. Private IPs are disallowed by default.")

	// Restricting the fallback to hosts known to reject blob HEADs keeps genuine 401s
	// (e.g. expired credentials) from spawning an extra doomed GET per HEAD everywhere else.
	blobHeadFallbackRegistries = flag.Slice("ocifetcher.blob_head_fallback_registries", []string{ecrPublicRegistry}, "Registry hosts whose rejected blob HEAD requests are retried as single-byte ranged GETs.")

	// blobsPathRegexp matches blob pull paths, "/v2/<name>/blobs/<digest>" per
	// https://github.com/opencontainers/distribution-spec/blob/main/spec.md#pulling-blobs.
	blobsPathRegexp = regexp.MustCompile(`^/v2/.+/blobs/[a-z0-9+._-]+:[a-zA-Z0-9=_-]+$`)
)

// Client makes authenticated requests to remote registries. It reuses logins
// per repository and credentials, but never caches a registry's answers: every
// call makes a request.
type Client struct {
	allowedPrivateIPs []*net.IPNet
	mirrors           []interfaces.MirrorConfig

	mu        sync.Mutex
	pullerLRU lru.LRU[*pullerLRUEntry]
}

// New returns a Client configured by the
// executor.container_registry_* flags.
func New() (*Client, error) {
	allowedPrivateIPs, err := ParseAllowedPrivateIPs()
	if err != nil {
		return nil, err
	}
	remote.SetAllowedPrivateIPs(allowedPrivateIPs)
	pullerLRU, err := lru.New[*pullerLRUEntry](&lru.Config[*pullerLRUEntry]{
		SizeFn:  func(_ *pullerLRUEntry) int64 { return 1 },
		MaxSize: int64(pullerLRUMaxEntries),
	})
	if err != nil {
		return nil, status.InternalErrorf("error initializing puller cache: %s", err)
	}
	return &Client{
		allowedPrivateIPs: allowedPrivateIPs,
		mirrors:           Mirrors(),
		pullerLRU:         pullerLRU,
	}, nil
}

// FetchBlob opens the blob for reading and returns its media type and size,
// which are empty and 0 if they could not be determined.
func (s *Client) FetchBlob(ctx context.Context, digestRef ctrname.Digest, creds *rgpb.Credentials) (io.ReadCloser, string, int64, error) {
	// All HTTP-triggering calls (Compressed, MediaType, Size) must be
	// inside the retry scope so that token refresh covers them, not just
	// the lazy Layer() reference creation.
	//
	// MediaType and Size are fetched before Compressed so that there is
	// no open ReadCloser to leak if they fail and trigger a retry.
	// They are best-effort: failures are logged but don't prevent
	// streaming the blob data. Caching is skipped when metadata is
	// unavailable.
	var mediaType string
	var size int64
	rc, err := withPullerRetry(ctx, s, digestRef, creds, func(puller *remote.Puller) (io.ReadCloser, error) {
		layer, err := puller.Layer(ctx, digestRef)
		if err != nil {
			return nil, err
		}
		// Best-effort metadata for read-through caching.
		if mt, err := layer.MediaType(); err != nil {
			log.CtxWarningf(ctx, "Could not get media type for layer: %s", err)
		} else {
			mediaType = string(mt)
		}
		if sz, err := layer.Size(); err != nil {
			log.CtxWarningf(ctx, "Could not get size for layer: %s", err)
		} else {
			size = sz
		}
		return layer.Compressed()
	})
	if err != nil {
		return nil, "", 0, err
	}
	return rc, mediaType, size, nil
}

// FetchBlobMetadataFromRemote sends a HEAD request for the blob to its registry,
// authenticated with creds.
func (s *Client) FetchBlobMetadataFromRemote(ctx context.Context, digestRef ctrname.Digest, creds *rgpb.Credentials) (*ofpb.FetchBlobMetadataResponse, error) {
	return withPullerRetry(ctx, s, digestRef, creds, func(puller *remote.Puller) (*ofpb.FetchBlobMetadataResponse, error) {
		layer, err := puller.Layer(ctx, digestRef)
		if err != nil {
			return nil, err
		}
		size, err := layer.Size()
		if err != nil {
			return nil, err
		}
		mediaType, err := layer.MediaType()
		if err != nil {
			return nil, err
		}
		return &ofpb.FetchBlobMetadataResponse{
			Size:      size,
			MediaType: string(mediaType),
		}, nil
	})
}

// HeadManifest sends a HEAD request for the manifest to its registry,
// authenticated with creds.
func (s *Client) HeadManifest(ctx context.Context, imageRef ctrname.Reference, creds *rgpb.Credentials) (*ctr.Descriptor, error) {
	return withPullerRetry(ctx, s, imageRef, creds, func(puller *remote.Puller) (*ctr.Descriptor, error) {
		return puller.Head(ctx, imageRef)
	})
}

// GetManifest sends a GET request for the manifest to its registry,
// authenticated with creds.
func (s *Client) GetManifest(ctx context.Context, imageRef ctrname.Reference, creds *rgpb.Credentials) (*remote.Descriptor, error) {
	return withPullerRetry(ctx, s, imageRef, creds, func(puller *remote.Puller) (*remote.Descriptor, error) {
		return puller.Get(ctx, imageRef)
	})
}

func (s *Client) getRemoteOpts(ctx context.Context, creds *rgpb.Credentials) []remote.Option {
	opts := []remote.Option{
		remote.WithContext(ctx),
		// Do not limit the number of concurrent blob downloads from a single puller.
		remote.WithJobs(math.MaxInt32),
	}

	if creds != nil && creds.GetUsername() != "" && creds.GetPassword() != "" {
		opts = append(opts, remote.WithAuth(&authn.Basic{
			Username: creds.GetUsername(),
			Password: creds.GetPassword(),
		}))
	}

	client := httpclient.New(s.allowedPrivateIPs, "oci_fetcher")
	// The mirror transport sits inside the client, below the blob HEAD fallback transport, so
	// the fallback's allowlist check sees original registry hostnames rather than mirror
	// hostnames and its ranged GETs get the same mirror rewriting as any other request.
	if len(s.mirrors) > 0 {
		client.Transport = NewMirrorTransport(client.Transport, s.mirrors)
	}
	opts = append(opts, remote.WithTransport(NewBlobHeadFallbackTransport(client)))

	return opts
}

func (s *Client) getOrCreatePuller(ctx context.Context, imageRef ctrname.Reference, creds *rgpb.Credentials) (*remote.Puller, error) {
	key := pullerKey(imageRef, creds)

	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.pullerLRU.Get(key)

	if ok {
		return entry.puller, nil
	}

	remoteOpts := s.getRemoteOpts(ctx, creds)
	puller, err := remote.NewPuller(remoteOpts...)
	if err != nil {
		return nil, status.InternalErrorf("error creating puller: %s", err)
	}
	s.pullerLRU.Add(key, &pullerLRUEntry{puller: puller})

	return puller, nil
}

func (s *Client) evictPuller(imageRef ctrname.Reference, creds *rgpb.Credentials) {
	key := pullerKey(imageRef, creds)
	s.mu.Lock()
	s.pullerLRU.Remove(key)
	s.mu.Unlock()
}

func pullerKey(ref ctrname.Reference, creds *rgpb.Credentials) string {
	if creds == nil {
		return hash.Strings(
			ref.Context().RegistryStr(),
			ref.Context().RepositoryStr(),
			"",
			"",
		)
	}
	return hash.Strings(
		ref.Context().RegistryStr(),
		ref.Context().RepositoryStr(),
		creds.GetUsername(),
		creds.GetPassword(),
	)
}

// withPullerRetry handles the common pattern of executing an operation with a puller,
// evicting and retrying on failure due to expired tokens.
func withPullerRetry[T any](
	ctx context.Context,
	s *Client,
	ref ctrname.Reference,
	creds *rgpb.Credentials,
	op func(puller *remote.Puller) (T, error),
) (T, error) {
	var zero T

	puller, err := s.getOrCreatePuller(ctx, ref, creds)
	if err != nil {
		return zero, err
	}

	result, err := op(puller)
	if err == nil {
		return result, nil
	}
	// Puller initialization caches errors, including cancellation from earlier
	// requests. Only the current request's context should prevent a retry.
	if ctx.Err() != nil {
		return zero, err
	}
	// Pullers from the LRU may have expired Bearer tokens, so we evict and retry on most errors.
	s.evictPuller(ref, creds)
	// The transport already retried 429s with backoff, so retrying again would
	// only add load to a registry that is rate limiting us.
	var transportErr *transport.Error
	if errors.As(err, &transportErr) && transportErr.StatusCode == http.StatusTooManyRequests {
		return zero, RemoteRegistryError(err, "could not fetch from remote registry")
	}
	puller, err = s.getOrCreatePuller(ctx, ref, creds)
	if err != nil {
		return zero, err
	}

	result, err = op(puller)
	if err != nil && ctx.Err() != nil {
		return zero, err
	}
	if err != nil {
		s.evictPuller(ref, creds)
		return zero, RemoteRegistryError(err, "could not fetch from remote registry")
	}

	return result, nil
}

// RemoteRegistryError converts an error from a remote registry request into a
// status error classified by HTTP status code when one is available, falling
// back to Unavailable otherwise. msg is a human-readable prefix describing the
// operation that failed.
func RemoteRegistryError(err error, msg string) error {
	var transportErr *transport.Error
	if !errors.As(err, &transportErr) {
		return status.UnavailableErrorf("%s: %s", msg, err)
	}
	return RegistryErrorFromHTTPStatusCode(
		transportErr.StatusCode,
		fmt.Sprintf("%s: remote registry HTTP status %d: %s", msg, transportErr.StatusCode, err),
	)
}

// RegistryErrorFromHTTPStatusCode returns a status error for a remote registry
// request failure when the HTTP status code is known.
func RegistryErrorFromHTTPStatusCode(httpStatusCode int, msg string) error {
	switch httpStatusCode {
	case http.StatusBadRequest:
		return status.InvalidArgumentError(msg)
	case http.StatusUnauthorized:
		return status.UnauthenticatedError(msg)
	case http.StatusForbidden:
		return status.PermissionDeniedError(msg)
	case http.StatusNotFound:
		return status.NotFoundError(msg)
	case http.StatusTooManyRequests:
		return status.ResourceExhaustedError(msg)
	}
	if httpStatusCode >= http.StatusBadRequest && httpStatusCode < http.StatusInternalServerError {
		return status.InvalidArgumentError(msg)
	}
	return status.UnavailableError(msg)
}

type pullerLRUEntry struct {
	puller *remote.Puller
}

func ParseAllowedPrivateIPs() ([]*net.IPNet, error) {
	allowedPrivateIPNets := make([]*net.IPNet, 0, len(*allowedPrivateIPs))
	for _, r := range *allowedPrivateIPs {
		_, ipNet, err := net.ParseCIDR(r)
		if err != nil {
			return nil, status.InvalidArgumentErrorf("invalid value %q for executor.container_registry_allowed_private_ips flag: %s", r, err)
		}
		allowedPrivateIPNets = append(allowedPrivateIPNets, ipNet)
	}
	return allowedPrivateIPNets, nil
}

func Mirrors() []interfaces.MirrorConfig {
	return *mirrors
}

// NewBlobHeadFallbackTransport wraps client's transport to retry blob HEAD requests that
// registries in blobHeadFallbackRegistries reject with 401 or 405 as single-byte ranged GETs.
func NewBlobHeadFallbackTransport(client *http.Client) http.RoundTripper {
	return &blobHeadFallbackTransport{client: client}
}

var _ http.RoundTripper = (*blobHeadFallbackTransport)(nil)

type blobHeadFallbackTransport struct {
	client *http.Client
}

func (t *blobHeadFallbackTransport) RoundTrip(in *http.Request) (*http.Response, error) {
	resp, err := t.client.Transport.RoundTrip(in)
	if err != nil || in.Method != http.MethodHead || !blobHeadFallbackHost(in.URL.Hostname()) || !blobsPathRegexp.MatchString(in.URL.Path) {
		return resp, err
	}
	// If HEAD is not allowed (405) then fall back to a GET.
	// `public.ecr.aws` returns 401 instead of an explicit 405, so we fall back to GET in that case as well.
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusMethodNotAllowed {
		return resp, nil
	}
	fallbackResp, fallbackErr := t.rangedGet(in)
	if fallbackErr != nil {
		log.CtxDebugf(in.Context(), "Ranged GET fallback for blob HEAD request that failed with HTTP status %d did not succeed either: %s", resp.StatusCode, fallbackErr)
		return resp, nil
	}
	resp.Body.Close()
	return fallbackResp, nil
}

// blobHeadFallbackHost reports whether hostname is on the blob HEAD fallback allowlist.
func blobHeadFallbackHost(hostname string) bool {
	for _, h := range *blobHeadFallbackRegistries {
		if strings.EqualFold(hostname, h) {
			return true
		}
	}
	return false
}

// rangedGet reissues a rejected blob HEAD request as a single-byte ranged GET and synthesizes
// an equivalent HEAD response, with the full blob size from Content-Range or Content-Length.
func (t *blobHeadFallbackTransport) rangedGet(headReq *http.Request) (*http.Response, error) {
	req := headReq.Clone(headReq.Context())
	req.Method = http.MethodGet
	req.Header.Set("Range", blobHeadFallbackRange)
	// client.Do follows redirects to blob CDNs, stripping Authorization on cross-host redirects.
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	size, err := blobSizeFromRangedGetResponse(resp)
	// Drain a range-honoring response (a single byte) so its connection can be reused; a body
	// left unread beyond this (a registry that ignored Range) is aborted by the close instead.
	io.Copy(io.Discard, io.LimitReader(resp.Body, blobHeadFallbackDrainLimit))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	out := &http.Response{
		Status:        fmt.Sprintf("%d %s", http.StatusOK, http.StatusText(http.StatusOK)),
		StatusCode:    http.StatusOK,
		Proto:         resp.Proto,
		ProtoMajor:    resp.ProtoMajor,
		ProtoMinor:    resp.ProtoMinor,
		Header:        resp.Header.Clone(),
		Body:          http.NoBody,
		ContentLength: size,
		Request:       headReq,
	}
	out.Header.Del("Content-Range")
	// Content-Encoding describes the ranged GET's body, which the synthesized response doesn't
	// carry; drop it so the result reads like a real HEAD response.
	out.Header.Del("Content-Encoding")
	out.Header.Set("Content-Length", strconv.FormatInt(size, 10))
	return out, nil
}

// blobSizeFromRangedGetResponse extracts the full blob size from a single-byte ranged GET response.
func blobSizeFromRangedGetResponse(resp *http.Response) (int64, error) {
	switch resp.StatusCode {
	case http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
		// "Content-Range: bytes 0-0/123" (206), or "bytes */0" (416, zero-length blob).
		contentRange := resp.Header.Get("Content-Range")
		slash := strings.LastIndexByte(contentRange, '/')
		if slash < 0 {
			return 0, status.UnavailableErrorf("missing or malformed Content-Range header %q", contentRange)
		}
		if contentRange[slash+1:] == "*" {
			// RFC 9110 permits "bytes 0-0/*" for an unknown complete length.
			return 0, status.UnavailableErrorf("Content-Range header %q reports an unknown blob size", contentRange)
		}
		size, err := strconv.ParseInt(contentRange[slash+1:], 10, 64)
		if err != nil || size < 0 {
			return 0, status.UnavailableErrorf("malformed Content-Range header %q", contentRange)
		}
		return size, nil
	case http.StatusOK:
		if resp.ContentLength < 0 {
			return 0, status.UnavailableError("response reports an unknown content length")
		}
		return resp.ContentLength, nil
	}
	return 0, status.UnavailableErrorf("HTTP status %d", resp.StatusCode)
}

// NewMirrorTransport wraps an http.RoundTripper with registry mirror support.
// Requests matching a mirror's OriginalURL are rewritten to the MirrorURL,
// with automatic fallback to the original URL on failure.
func NewMirrorTransport(inner http.RoundTripper, mirrors []interfaces.MirrorConfig) http.RoundTripper {
	return &mirrorTransport{
		inner:   inner,
		mirrors: mirrors,
	}
}

// verify that mirrorTransport implements the RoundTripper interface.
var _ http.RoundTripper = (*mirrorTransport)(nil)

type mirrorTransport struct {
	inner   http.RoundTripper
	mirrors []interfaces.MirrorConfig
}

func (t *mirrorTransport) RoundTrip(in *http.Request) (out *http.Response, err error) {
	for _, mirror := range t.mirrors {
		if match, err := matchesMirror(mirror, in.URL); err == nil && match {
			mirroredRequest, err := rewriteToMirror(mirror, in)
			if err != nil {
				log.CtxErrorf(in.Context(), "error mirroring request: %s", err)
				continue
			}
			out, err := t.inner.RoundTrip(mirroredRequest)
			if err != nil {
				log.CtxErrorf(in.Context(), "mirror err: %s", err)
				continue
			}
			if out.StatusCode < http.StatusOK || out.StatusCode >= 300 {
				fallbackRequest, err := rewriteFallback(mirror, in)
				if err != nil {
					log.CtxErrorf(in.Context(), "error rewriting fallback request: %s", err)
					continue
				}
				return t.inner.RoundTrip(fallbackRequest)
			}
			return out, nil
		}
	}
	return t.inner.RoundTrip(in)
}

func matchesMirror(mc interfaces.MirrorConfig, u *url.URL) (bool, error) {
	originalURL, err := url.Parse(mc.OriginalURL)
	if err != nil {
		return false, status.InvalidArgumentErrorf("invalid mirror original URL %q: %s", mc.OriginalURL, err)
	}
	return originalURL.Host == u.Host, nil
}

func rewriteToMirror(mc interfaces.MirrorConfig, originalRequest *http.Request) (*http.Request, error) {
	mirrorURL, err := url.Parse(mc.MirrorURL)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("invalid mirror URL %q: %s", mc.MirrorURL, err)
	}
	originalURL := originalRequest.URL.String()
	req := originalRequest.Clone(originalRequest.Context())
	req.URL.Scheme = mirrorURL.Scheme
	req.URL.Host = mirrorURL.Host
	// Set X-Forwarded-Host so the mirror knows which remote registry to make requests to.
	// ociregistry looks for this header and will default to forwarding requests to Docker Hub if not found.
	req.Header.Set("X-Forwarded-Host", originalRequest.URL.Host)
	log.CtxDebugf(originalRequest.Context(), "%q rewritten to %s", originalURL, req.URL.String())
	return req, nil
}

func rewriteFallback(mc interfaces.MirrorConfig, originalRequest *http.Request) (*http.Request, error) {
	originalURL, err := url.Parse(mc.OriginalURL)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("invalid fallback URL %q: %s", mc.OriginalURL, err)
	}
	req := originalRequest.Clone(originalRequest.Context())
	req.URL.Scheme = originalURL.Scheme
	req.URL.Host = originalURL.Host
	log.CtxDebugf(originalRequest.Context(), "(fallback) %q rewritten to %s", originalURL, req.URL.String())
	return req, nil
}
