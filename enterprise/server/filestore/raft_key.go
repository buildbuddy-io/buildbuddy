package filestore

import (
	"bytes"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

// The raft cache's key for a file record:
//
//	PT<partition>/<group ID>/<digest>/<digest function>/<cas|ac>/<instance hash>/<encryption key ID>/v1
//
// It is not a PebbleKey, and its version is not part of that sequence:
// a PebbleKey cannot be converted to it or from it.
//
// The group ID comes first, for CAS as well as AC, so that a group's keys are
// contiguous. Nothing else comes before the digest, so that all of a group's
// keys are spread evenly over its ranges.
//
// The digest is raw bytes, which can include the separator, so the fields on
// each side of it are found by position: every field is present, even when
// empty.
const raftKeySuffix = "/v1"

// RaftKeyFields are the fields of a raft cache key.
type RaftKeyFields struct {
	PartitionID string
	GroupID     string
	CacheType   rspb.CacheType
	// DigestHash is the raw bytes hash (not hex). It is a sub-slice of the parsed key.
	DigestHash         []byte
	DigestFunction     repb.DigestFunction_Value
	RemoteInstanceHash string
	EncryptionKeyID    string
}

// RaftKey returns the raft cache's key for r.
func RaftKey(r *sgpb.FileRecord) ([]byte, error) {
	partID, groupID, isolation, remoteInstanceHash, hash, err := fileRecordSegments(r)
	if err != nil {
		return nil, err
	}
	if groupID == "" {
		return nil, status.FailedPreconditionError("cannot make raft key: missing group ID")
	}
	digestFunction := r.GetDigestFunction()
	// This also rejects an unknown digest function.
	if len(hash) != digest.HashLength(digestFunction) {
		return nil, status.FailedPreconditionErrorf("cannot make raft key: hash %q is not a %s hash", hash, digestFunction)
	}
	encryptionKeyID := r.GetEncryption().GetKeyId()

	// 33 is the group ID (22), the digest function (2), the separators (6)
	// and the suffix (3).
	n := len(PartitionDirectoryPrefix) + len(partID) + len(isolation) + hex.DecodedLen(len(hash)) + len(remoteInstanceHash) + len(encryptionKeyID) + 33
	key := make([]byte, 0, n)
	key = append(key, PartitionDirectoryPrefix...)
	key = append(append(key, partID...), '/')
	key = append(appendFixedWidthGroupID(key, remapANONToFixedGroupID(groupID)), '/')
	key, err = hex.AppendDecode(key, []byte(hash))
	if err != nil {
		return nil, status.FailedPreconditionErrorf("cannot make raft key: hash %q is not hex", hash)
	}
	key = strconv.AppendInt(append(key, '/'), int64(digestFunction), 10)
	key = append(append(key, '/'), isolation...)
	key = append(append(key, '/'), remoteInstanceHash...)
	key = append(append(key, '/'), encryptionKeyID...)
	return append(key, raftKeySuffix...), nil
}

// ParseRaftKey parses a key made by RaftKey.
func ParseRaftKey(key []byte) (RaftKeyFields, error) {
	errInvalid := func() (RaftKeyFields, error) {
		return RaftKeyFields{}, status.InvalidArgumentErrorf("cannot parse %q as a raft key", key)
	}
	rest, ok := bytes.CutSuffix(key, []byte(raftKeySuffix))
	if !ok {
		return errInvalid()
	}
	// No field other than the digest contains a separator, so the fields
	// after it are cut from the end, and the ones before it from the start.
	var tail [4][]byte // digest function, cache type, instance hash, encryption key ID
	for i := len(tail) - 1; i >= 0; i-- {
		j := bytes.LastIndexByte(rest, '/')
		if j < 0 {
			return errInvalid()
		}
		rest, tail[i] = rest[:j], rest[j+1:]
	}
	var head [2][]byte // partition, group ID
	for i := range head {
		j := bytes.IndexByte(rest, '/')
		if j < 0 {
			return errInvalid()
		}
		head[i], rest = rest[:j], rest[j+1:]
	}
	rawHash := rest

	partID, ok := bytes.CutPrefix(head[0], []byte(PartitionDirectoryPrefix))
	if !ok || len(partID) == 0 || len(head[1]) == 0 {
		return errInvalid()
	}
	var cacheType rspb.CacheType
	switch string(tail[1]) {
	case "cas":
		cacheType = rspb.CacheType_CAS
	case "ac":
		cacheType = rspb.CacheType_AC
	default:
		return errInvalid()
	}
	intDigestFunction, err := strconv.Atoi(string(tail[0]))
	digestFunction := repb.DigestFunction_Value(intDigestFunction)
	// The length check also rejects an unknown digest function.
	if err != nil || hex.EncodedLen(len(rawHash)) != digest.HashLength(digestFunction) {
		return errInvalid()
	}
	return RaftKeyFields{
		PartitionID:        string(partID),
		GroupID:            remapFixedToANONGroupID(trimFixedWidthGroupID(string(head[1]))),
		CacheType:          cacheType,
		DigestHash:         rawHash,
		DigestFunction:     digestFunction,
		RemoteInstanceHash: string(tail[2]),
		EncryptionKeyID:    string(tail[3]),
	}, nil
}

// RaftKeyGroupPrefix returns the prefix that key shares with every key of its
// partition and group, or nil if key has no group ID. It does not check that
// key is a valid raft key.
func RaftKeyGroupPrefix(key []byte) []byte {
	i := bytes.IndexByte(key, '/')
	if i < 0 {
		return nil
	}
	j := bytes.IndexByte(key[i+1:], '/')
	if j < 0 {
		return nil
	}
	return key[:i+j+2]
}

// appendFixedWidthGroupID appends FixedWidthGroupID(groupID) to dst.
func appendFixedWidthGroupID(dst []byte, groupID string) []byte {
	digits, ok := strings.CutPrefix(groupID, GroupIDPrefix)
	if !ok {
		return append(dst, groupID...)
	}
	dst = append(dst, GroupIDPrefix...)
	for range 20 - len(digits) {
		dst = append(dst, '0')
	}
	return append(dst, digits...)
}
