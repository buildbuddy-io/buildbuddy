package metacache_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/kms"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/metacache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/crypter_service"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/mockmetadata"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/rpc/interceptors"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	mdspb "github.com/buildbuddy-io/buildbuddy/proto/metadata_service"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

const MB = 1_000_000

var emptyUserMap = testauth.TestUsers()

func getAnonContext(t testing.TB, env environment.Env) context.Context {
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), env.GetAuthenticator())
	require.NoError(t, err)
	return ctx
}

func runMetacache(t testing.TB, te *real_environment.RealEnv, clock clockwork.Clock, partialOpts metacache.Options) *metacache.Cache {
	t.Helper()

	if partialOpts.GCSTTLDays == 0 {
		t.Fatal("opts.GCSTTLDays must be set")
	}
	opts := partialOpts

	mockGCS := mockgcs.New(clock)
	mockGCS.SetBucketCustomTimeTTL(context.TODO(), int64(opts.GCSTTLDays))
	opts.FileStorer = filestore.New(filestore.WithGCSBlobstore(mockGCS, "one-bucket"))

	mm, err := mockmetadata.NewServer(1e6 /*maxSizeBytes*/, opts.FileStorer)
	require.NoError(t, err)

	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	mdspb.RegisterMetadataServiceServer(te.GetGRPCServer(), mm)
	conn, err := testenv.LocalGRPCConn(t,
		te.GetServerContext(),
		lis,
		interceptors.GetUnaryClientIdentityInterceptor(te),
		interceptors.GetStreamClientIdentityInterceptor(te),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	go runServer()

	opts.Clock = clock
	opts.MetadataClient = mdspb.NewMetadataServiceClient(conn)

	bc, err := metacache.New(te, opts)
	require.NoError(t, err)
	return bc
}

func TestReadWrite(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name: "TestReadWrite",

		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,

		GCSTTLDays: 1,
	}
	bc := runMetacache(t, te, clock, options)

	testSizes := []int64{
		1, 10, 100, 256, 512, 1000, 1024, 2 * 1024, 10000, 1000000,
	}
	for _, testSize := range testSizes {
		desc := fmt.Sprintf("size_%d", testSize)
		t.Run(desc, func(t *testing.T) {
			rn, buf := testdigest.RandomCASResourceBuf(t, testSize)
			// Use Writer() to set the bytes in the cache.
			wc, err := bc.Writer(ctx, rn)
			require.NoError(t, err, "Error getting %q writer", rn.GetDigest().GetHash())
			_, err = wc.Write(buf)
			require.NoError(t, err)
			err = wc.Commit()
			require.NoError(t, err)
			err = wc.Close()
			require.NoError(t, err)

			// Use Reader() to get the bytes from the cache.
			reader, err := bc.Reader(ctx, rn, 0, 0)
			require.NoError(t, err, "Error getting %q reader", rn.GetDigest().GetHash())
			d2 := testdigest.ReadDigestAndClose(t, reader)
			require.Equal(t, rn.GetDigest().GetHash(), d2.GetHash())
		})
	}
}

func TestGetSet(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name: "TestGetSet",

		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,

		GCSTTLDays: 1,
	}
	bc := runMetacache(t, te, clock, options)

	testSizes := []int64{
		1, 10, 100, 256, 512, 1000,
	}
	for _, testSize := range testSizes {
		desc := fmt.Sprintf("size_%d", testSize)
		t.Run(desc, func(t *testing.T) {
			rn, buf := testdigest.RandomCASResourceBuf(t, testSize)
			err := bc.Set(ctx, rn, interfaces.CacheValue{Data: buf})
			require.NoError(t, err)

			gotBuf, err := bc.Get(ctx, rn)
			require.NoError(t, err)
			require.Equal(t, buf, gotBuf.Data)
		})
	}

}

func TestFindMissing(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name: "TestFindMissing",

		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,

		GCSTTLDays: 1,
	}
	bc := runMetacache(t, te, clock, options)

	testSizes := []int64{50, 100, 1000, 1500, 10000}
	for _, testSize := range testSizes {
		desc := fmt.Sprintf("size_%d", testSize)
		t.Run(desc, func(t *testing.T) {
			r, buf := testdigest.RandomCASResourceBuf(t, testSize)
			notSetR1, _ := testdigest.RandomCASResourceBuf(t, testSize)
			notSetR2, _ := testdigest.RandomCASResourceBuf(t, testSize)

			err := bc.Set(ctx, r, interfaces.CacheValue{Data: buf})
			require.NoError(t, err)

			rns := []*rspb.ResourceName{r, notSetR1, notSetR2}
			missing, err := bc.FindMissing(ctx, rns)
			require.NoError(t, err)
			require.ElementsMatch(t, []*repb.Digest{notSetR1.GetDigest(), notSetR2.GetDigest()}, missing)

			rns = []*rspb.ResourceName{r}
			missing, err = bc.FindMissing(ctx, rns)
			require.NoError(t, err)
			require.Empty(t, missing)
		})
	}
}

// Invalid digests can't be looked up, so FindMissing must report them as
// missing (like pebble_cache does) rather than failing the whole batch.
func TestFindMissingWithInvalidDigests(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name: "TestFindMissingWithInvalidDigests",

		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,

		GCSTTLDays: 1,
	}
	bc := runMetacache(t, te, clock, options)

	present, buf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, bc.Set(ctx, present, interfaces.CacheValue{Data: buf}))
	absent, _ := testdigest.RandomCASResourceBuf(t, 100)

	badHashLength := &rspb.ResourceName{
		Digest:         &repb.Digest{Hash: "invalid-hash", SizeBytes: 100},
		CacheType:      rspb.CacheType_CAS,
		DigestFunction: repb.DigestFunction_SHA256,
	}
	notHex := &rspb.ResourceName{
		Digest: &repb.Digest{
			Hash:      "ZZZZc44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			SizeBytes: 100,
		},
		CacheType:      rspb.CacheType_CAS,
		DigestFunction: repb.DigestFunction_SHA256,
	}
	negativeSize := &rspb.ResourceName{
		Digest: &repb.Digest{
			Hash:      strings.Repeat("a", 64),
			SizeBytes: -1,
		},
		CacheType:      rspb.CacheType_CAS,
		DigestFunction: repb.DigestFunction_SHA256,
	}

	// Interleave invalid digests between valid ones so a positional bug
	// would misattribute or run off the end of the responses.
	rns := []*rspb.ResourceName{badHashLength, present, notHex, absent, negativeSize}
	missing, err := bc.FindMissing(ctx, rns)
	require.NoError(t, err)
	require.ElementsMatch(t, []*repb.Digest{
		badHashLength.GetDigest(),
		notHex.GetDigest(),
		absent.GetDigest(),
		negativeSize.GetDigest(),
	}, missing)

	// A batch with only invalid digests reports all of them missing.
	missing, err = bc.FindMissing(ctx, []*rspb.ResourceName{badHashLength, notHex})
	require.NoError(t, err)
	require.ElementsMatch(t, []*repb.Digest{badHashLength.GetDigest(), notHex.GetDigest()}, missing)

	// Contains goes through FindMissing and must say false, not error.
	contains, err := bc.Contains(ctx, badHashLength)
	require.NoError(t, err)
	require.False(t, contains)
}

func generateKMSKey(t *testing.T, kmsDir string, id string) string {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	err = os.WriteFile(filepath.Join(kmsDir, id), key, 0644)
	require.NoError(t, err)
	return "local-insecure-kms://" + id
}

func createKey(t *testing.T, env environment.Env, keyID, groupID, groupKeyURI string) (*tables.EncryptionKey, *tables.EncryptionKeyVersion) {
	kmsClient := env.GetKMS()

	masterKeyPart := make([]byte, 32)
	_, err := rand.Read(masterKeyPart)
	require.NoError(t, err)
	groupKeyPart := make([]byte, 32)
	_, err = rand.Read(groupKeyPart)
	require.NoError(t, err)

	masterAEAD, err := kmsClient.FetchMasterKey()
	require.NoError(t, err)
	encMasterKeyPart, err := masterAEAD.Encrypt(masterKeyPart, []byte(groupID))
	require.NoError(t, err)

	groupAEAD, err := kmsClient.FetchKey(groupKeyURI)
	require.NoError(t, err)
	encGroupKeyPart, err := groupAEAD.Encrypt(groupKeyPart, []byte(groupID))
	require.NoError(t, err)

	key := &tables.EncryptionKey{
		EncryptionKeyID: keyID,
		GroupID:         groupID,
	}
	keyVersion := &tables.EncryptionKeyVersion{
		EncryptionKeyID:    keyID,
		Version:            1,
		MasterEncryptedKey: encMasterKeyPart,
		GroupKeyURI:        groupKeyURI,
		GroupEncryptedKey:  encGroupKeyPart,
	}
	return key, keyVersion
}

func getCrypterEnv(t *testing.T) (*testenv.TestEnv, string) {
	kmsDir := testfs.MakeTempDir(t)
	masterKeyURI := generateKMSKey(t, kmsDir, "masterKey")

	flags.Set(t, "keystore.local_insecure_kms_directory", kmsDir)
	flags.Set(t, "keystore.master_key_uri", masterKeyURI)
	env := testenv.GetTestEnv(t)
	err := kms.Register(env)
	require.NoError(t, err)
	err = crypter_service.Register(env)
	require.NoError(t, err)
	return env, kmsDir
}

func TestEncryption(t *testing.T) {
	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 200,
			digestSize:             100,
		},
		{
			desc:                   "non-inlined",
			maxInlineFileSizeBytes: 100,
			digestSize:             1000,
		},
	}

	withKey := []bool{false, true}

	for _, tc := range testCases {
		for _, isKeyAvailable := range withKey {
			desc := fmt.Sprintf("%s_is_key_available_%t", tc.desc, isKeyAvailable)
			t.Run(desc, func(t *testing.T) {
				te, kmsDir := getCrypterEnv(t)

				userID := "US123"
				groupID := "GR123"
				groupKeyID := "EK123"
				user := testauth.User(userID, groupID)
				user.CacheEncryptionEnabled = true
				users := map[string]interfaces.UserInfo{userID: user}
				auther := testauth.NewTestAuthenticator(t, users)
				te.SetAuthenticator(auther)

				ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
				require.NoError(t, err)

				if isKeyAvailable {
					group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
					key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
					err = te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
					require.NoError(t, err)
					err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
					require.NoError(t, err)
				}

				clock := clockwork.NewFakeClock()
				options := metacache.Options{
					Name:                        desc,
					MaxInlineFileSizeBytes:      tc.maxInlineFileSizeBytes,
					MinBytesAutoZstdCompression: 100,
					GCSTTLDays:                  1,
				}
				bc := runMetacache(t, te, clock, options)

				rn, buf := testdigest.RandomCASResourceBuf(t, tc.digestSize)
				err = bc.Set(ctx, rn, interfaces.CacheValue{Data: buf})
				if !isKeyAvailable {
					require.ErrorContains(t, err, "no key available")
				} else {
					readBuf, err := bc.Get(ctx, rn)
					require.NoError(t, err)
					require.Equal(t, buf, readBuf.Data)
				}
			})
		}
	}
}

func randomDigests(t *testing.T, sizes ...int64) map[*rspb.ResourceName]interfaces.CacheValue {
	m := make(map[*rspb.ResourceName]interfaces.CacheValue)
	for _, size := range sizes {
		rn, buf := testdigest.RandomCASResourceBuf(t, size)
		m[rn] = interfaces.CacheValue{Data: buf}
	}
	return m
}

func TestMultiGetSet(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name: "TestGetSet",

		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,

		GCSTTLDays: 1,
	}
	bc := runMetacache(t, te, clock, options)

	digests := randomDigests(t, 10, 20, 11, 30, 1024, 40)
	err := bc.SetMulti(ctx, digests)
	require.NoError(t, err)

	resourceNames := make([]*rspb.ResourceName, 0, len(digests))
	for d := range digests {
		resourceNames = append(resourceNames, d)
	}

	m, err := bc.GetMulti(ctx, resourceNames)
	require.NoError(t, err)
	for rn := range digests {
		d := rn.GetDigest()
		rbuf, ok := m[d]
		require.True(t, ok, "Multi-get failed to return expected digest: %q", d.GetHash())
		d2, err := digest.Compute(bytes.NewReader(rbuf.Data), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		require.Equal(t, d.GetHash(), d2.GetHash(), "d=%v; d2=%v", d, d2)
	}
}

// CAS is content-addressed, so a blob written under one remote instance name
// must be readable under another. GetMulti pairs results to requests by
// position (not by re-deriving an instance-sensitive key), so this holds.
func TestGetMultiCrossInstance(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name:                        "TestGetMultiCrossInstance",
		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,
		GCSTTLDays:                  1,
	}
	bc := runMetacache(t, te, clock, options)

	// Write a CAS blob under one remote instance name.
	writeRN, buf := testdigest.NewRandomResourceAndBuf(t, 256, rspb.CacheType_CAS, "instance-a")
	require.NoError(t, bc.Set(ctx, writeRN, interfaces.CacheValue{Data: buf}))

	// Read the same content back under a different remote instance name.
	readRN := digest.NewResourceName(writeRN.GetDigest(), "instance-b", rspb.CacheType_CAS, repb.DigestFunction_SHA256).ToProto()
	m, err := bc.GetMulti(ctx, []*rspb.ResourceName{readRN})
	require.NoError(t, err)
	got, ok := m[readRN.GetDigest()]
	require.True(t, ok, "GetMulti should find a CAS blob written under a different instance name")
	require.Equal(t, buf, got.Data)
}

// AC entries stay instance-isolated: GetMulti must not leak one across
// instance names.
func TestGetMultiACInstanceIsolation(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name:                        "TestGetMultiACInstanceIsolation",
		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,
		GCSTTLDays:                  1,
	}
	bc := runMetacache(t, te, clock, options)

	// Write an AC entry under one remote instance name.
	writeRN, buf := testdigest.NewRandomResourceAndBuf(t, 256, rspb.CacheType_AC, "instance-a")
	require.NoError(t, bc.Set(ctx, writeRN, interfaces.CacheValue{Data: buf}))

	// The same AC digest under a different instance name must be a miss.
	readRN := digest.NewResourceName(writeRN.GetDigest(), "instance-b", rspb.CacheType_AC, repb.DigestFunction_SHA256).ToProto()
	m, err := bc.GetMulti(ctx, []*rspb.ResourceName{readRN})
	require.NoError(t, err)
	_, ok := m[readRN.GetDigest()]
	require.False(t, ok, "AC entry must not be returned under a different instance name")
}

// GetMulti with only misses returns an empty map (exercises the zero-hit
// chunking path).
func TestGetMultiAllMisses(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name:                        "TestGetMultiAllMisses",
		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,
		GCSTTLDays:                  1,
	}
	bc := runMetacache(t, te, clock, options)

	// Never written, so both are misses.
	r1, _ := testdigest.NewRandomResourceAndBuf(t, 100, rspb.CacheType_CAS, "")
	r2, _ := testdigest.NewRandomResourceAndBuf(t, 200, rspb.CacheType_CAS, "")
	m, err := bc.GetMulti(ctx, []*rspb.ResourceName{r1, r2})
	require.NoError(t, err)
	require.Empty(t, m)
}

// A miss in the middle of the request must not shift results: GetMulti relies
// on the metadata response being index-aligned to the request.
func TestGetMultiAlignmentWithMisses(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	options := metacache.Options{
		Name:                        "TestGetMultiAlignmentWithMisses",
		MaxInlineFileSizeBytes:      1000,
		MinBytesAutoZstdCompression: 100,
		GCSTTLDays:                  1,
	}
	bc := runMetacache(t, te, clock, options)

	present1, buf1 := testdigest.NewRandomResourceAndBuf(t, 100, rspb.CacheType_CAS, "")
	present2, buf2 := testdigest.NewRandomResourceAndBuf(t, 200, rspb.CacheType_CAS, "")
	require.NoError(t, bc.Set(ctx, present1, interfaces.CacheValue{Data: buf1}))
	require.NoError(t, bc.Set(ctx, present2, interfaces.CacheValue{Data: buf2}))
	// Never written, so it is a miss.
	absent, _ := testdigest.NewRandomResourceAndBuf(t, 150, rspb.CacheType_CAS, "")

	// Interleave a miss between two hits so a positional bug would misalign.
	m, err := bc.GetMulti(ctx, []*rspb.ResourceName{present1, absent, present2})
	require.NoError(t, err)
	require.Len(t, m, 2)
	require.Equal(t, buf1, m[present1.GetDigest()].Data)
	require.Equal(t, buf2, m[present2.GetDigest()].Data)
	_, ok := m[absent.GetDigest()]
	require.False(t, ok, "absent resource should not be returned")
}
