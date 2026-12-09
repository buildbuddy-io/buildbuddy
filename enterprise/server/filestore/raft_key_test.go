package filestore_test

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

const (
	raftKeyHash = "647c5961cba680d5deeba0169a64c8913d6b5b77495a1ee21c808ac6a514f309"
	// The instance hash of "remote_instance_name".
	raftKeyInstanceHash = "2364854541"
)

func raftKeyRecord() *sgpb.FileRecord {
	return &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:   rspb.CacheType_CAS,
			PartitionId: "foo",
			GroupId:     "GR123",
		},
		Digest:         &repb.Digest{Hash: raftKeyHash, SizeBytes: 123},
		DigestFunction: repb.DigestFunction_SHA256,
	}
}

func raftKey(t *testing.T, fr *sgpb.FileRecord) string {
	t.Helper()
	key, err := filestore.RaftKey(fr)
	require.NoError(t, err)
	return string(key)
}

// rawHash returns a hex hash as the raw bytes that raft keys hold.
func rawHash(t *testing.T, hash string) string {
	t.Helper()
	b, err := hex.DecodeString(hash)
	require.NoError(t, err)
	return string(b)
}

func TestRaftKey(t *testing.T) {
	fr := raftKeyRecord()
	prefix := "PTfoo/GR00000000000000000123/" + rawHash(t, raftKeyHash) + "/1/"

	// CAS keys have the group ID, but never an instance hash.
	assert.Equal(t, prefix+"cas///v1", raftKey(t, fr))
	fr.Isolation.RemoteInstanceName = "remote_instance_name"
	assert.Equal(t, prefix+"cas///v1", raftKey(t, fr))
	fr.Encryption = &sgpb.Encryption{KeyId: "EK456"}
	assert.Equal(t, prefix+"cas//EK456/v1", raftKey(t, fr))

	fr.Isolation.CacheType = rspb.CacheType_AC
	assert.Equal(t, prefix+"ac/"+raftKeyInstanceHash+"/EK456/v1", raftKey(t, fr))
	fr.Isolation.RemoteInstanceName = ""
	assert.Equal(t, prefix+"ac//EK456/v1", raftKey(t, fr))

	fr.Isolation.GroupId = "ANON"
	assert.Equal(t, "PTfoo/GR74042147050500190371/"+rawHash(t, raftKeyHash)+"/1/ac//EK456/v1", raftKey(t, fr))
}

func TestRaftKeyRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name             string
		cacheType        rspb.CacheType
		groupID          string
		instanceName     string
		hash             string
		digestFunction   repb.DigestFunction_Value
		encryptionKeyID  string
		wantInstanceHash string
	}{
		{
			name:           "cas",
			cacheType:      rspb.CacheType_CAS,
			groupID:        "GR123",
			hash:           raftKeyHash,
			digestFunction: repb.DigestFunction_SHA256,
		},
		{
			name:            "cas with every field",
			cacheType:       rspb.CacheType_CAS,
			groupID:         "GR14943031519658640574",
			instanceName:    "remote_instance_name",
			hash:            raftKeyHash,
			digestFunction:  repb.DigestFunction_BLAKE3,
			encryptionKeyID: "EK456",
		},
		{
			name:           "ac",
			cacheType:      rspb.CacheType_AC,
			groupID:        "ANON",
			hash:           raftKeyHash,
			digestFunction: repb.DigestFunction_SHA256,
		},
		{
			name:             "ac with every field",
			cacheType:        rspb.CacheType_AC,
			groupID:          "GR123",
			instanceName:     "remote_instance_name",
			hash:             raftKeyHash,
			digestFunction:   repb.DigestFunction_SHA256,
			encryptionKeyID:  "EK456",
			wantInstanceHash: raftKeyInstanceHash,
		},
		{
			name:           "sha1",
			cacheType:      rspb.CacheType_CAS,
			groupID:        "GR123",
			hash:           raftKeyHash[:40],
			digestFunction: repb.DigestFunction_SHA1,
		},
		{
			name:             "sha512",
			cacheType:        rspb.CacheType_AC,
			groupID:          "GR123",
			instanceName:     "remote_instance_name",
			hash:             raftKeyHash + raftKeyHash,
			digestFunction:   repb.DigestFunction_SHA512,
			wantInstanceHash: raftKeyInstanceHash,
		},
		{
			name:           "digest of separators",
			cacheType:      rspb.CacheType_CAS,
			groupID:        "GR123",
			hash:           strings.Repeat("2f", 32),
			digestFunction: repb.DigestFunction_SHA256,
		},
		{
			name:             "digest that looks like the end of a key",
			cacheType:        rspb.CacheType_AC,
			groupID:          "GR123",
			instanceName:     "remote_instance_name",
			hash:             hex.EncodeToString([]byte(strings.Repeat("/", 9) + "/1/ac/2364854541/EK1/v1")),
			digestFunction:   repb.DigestFunction_SHA256,
			encryptionKeyID:  "EK456",
			wantInstanceHash: raftKeyInstanceHash,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fr := &sgpb.FileRecord{
				Isolation: &sgpb.Isolation{
					CacheType:          tc.cacheType,
					PartitionId:        "foo",
					GroupId:            tc.groupID,
					RemoteInstanceName: tc.instanceName,
				},
				Digest:         &repb.Digest{Hash: tc.hash, SizeBytes: 123},
				DigestFunction: tc.digestFunction,
			}
			if tc.encryptionKeyID != "" {
				fr.Encryption = &sgpb.Encryption{KeyId: tc.encryptionKeyID}
			}
			key, err := filestore.RaftKey(fr)
			require.NoError(t, err)
			got, err := filestore.ParseRaftKey(key)
			require.NoError(t, err, "%q", key)
			assert.Equal(t, filestore.RaftKeyFields{
				PartitionID:        "foo",
				GroupID:            tc.groupID,
				CacheType:          tc.cacheType,
				DigestHash:         []byte(rawHash(t, tc.hash)),
				DigestFunction:     tc.digestFunction,
				RemoteInstanceHash: tc.wantInstanceHash,
				EncryptionKeyID:    tc.encryptionKeyID,
			}, got, "%q", key)
		})
	}
}

func TestRaftKeyErrors(t *testing.T) {
	for name, change := range map[string]func(fr *sgpb.FileRecord){
		"no group ID":             func(fr *sgpb.FileRecord) { fr.Isolation.GroupId = "" },
		"hash is not hex":         func(fr *sgpb.FileRecord) { fr.Digest.Hash = strings.Repeat("z", len(raftKeyHash)) },
		"short hash":              func(fr *sgpb.FileRecord) { fr.Digest.Hash = raftKeyHash[2:] },
		"long hash":               func(fr *sgpb.FileRecord) { fr.Digest.Hash = raftKeyHash + "00" },
		"wrong digest function":   func(fr *sgpb.FileRecord) { fr.DigestFunction = repb.DigestFunction_SHA1 },
		"unknown digest function": func(fr *sgpb.FileRecord) { fr.DigestFunction = repb.DigestFunction_UNKNOWN },
	} {
		t.Run(name, func(t *testing.T) {
			fr := raftKeyRecord()
			change(fr)
			_, err := filestore.RaftKey(fr)
			assert.Error(t, err)
		})
	}
}

func TestParseRaftKeyErrors(t *testing.T) {
	raw := rawHash(t, raftKeyHash)
	prefix := "PTfoo/GR00000000000000000123/" + raw
	for name, key := range map[string]string{
		"empty":                     "",
		"short digest":              prefix[:len(prefix)-1] + "/1/cas///v1",
		"wrong digest function":     prefix + "/2/cas///v1",
		"unknown digest function":   prefix + "/0/cas///v1",
		"digest function is text":   prefix + "/x/cas///v1",
		"unknown cache type":        prefix + "/1/xx///v1",
		"missing field":             prefix + "/1/cas//v1",
		"no suffix":                 prefix + "/1/cas//",
		"other suffix":              prefix + "/1/cas///v6",
		"no partition prefix":       "foo/GR00000000000000000123/" + raw + "/1/cas///v1",
		"empty partition":           "PT/GR00000000000000000123/" + raw + "/1/cas///v1",
		"empty group ID":            "PTfoo//" + raw + "/1/cas///v1",
		"cache type before digest":  "PTfoo/GR00000000000000000123/cas/" + raw + "/1///v1",
		"pebble cache v6 key":       "PTfoo/" + raftKeyHash + "/1/cas/v6",
		"key with a v1 suffix only": "PTfoo/" + raftKeyHash + "/1/cas/v1",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := filestore.ParseRaftKey([]byte(key))
			assert.Error(t, err, "%q", key)
		})
	}
}

func TestRaftKeyGroupPrefix(t *testing.T) {
	key, err := filestore.RaftKey(raftKeyRecord())
	require.NoError(t, err)
	assert.Equal(t, "PTfoo/GR00000000000000000123/", string(filestore.RaftKeyGroupPrefix(key)))
	assert.Nil(t, filestore.RaftKeyGroupPrefix([]byte("PTfoo/")))
}
