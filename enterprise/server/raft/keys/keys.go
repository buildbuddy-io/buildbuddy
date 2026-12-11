package keys

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"

	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
)

type Key []byte

var (
	MinByte Key = []byte{0}
	MaxByte Key = []byte{math.MaxUint8}
)

func MakeKey(keys ...[]byte) []byte {
	return bytes.Join(keys, nil)
}

func (k Key) Next() Key {
	nk := make([]byte, len(k)+1)
	copy(nk, k)
	nk[len(nk)-1] = 0
	return nk
}

func RangeMetaKey(key Key) Key {
	return MakeKey([]byte{'\x02'}, key)
}

func SystemKey(key Key) Key {
	return MakeKey([]byte{'\x03'}, key)
}

func IsLocalKey(key Key) bool {
	if len(key) == 0 {
		return false
	}
	return key[0] == '\x01'
}

// Range returns a pair of keys that represent the upper and lower bounds of a
// range identified by the given key prefix.
func Range(key []byte) ([]byte, []byte) {
	return MakeKey(key, MinByte), MakeKey(key, MaxByte)
}

func appendReplicaDataPrefix(dst []byte, rangeID, replicaID uint64) []byte {
	dst = append(dst, 'c')
	dst = strconv.AppendUint(dst, rangeID, 10)
	dst = append(dst, 'n')
	dst = strconv.AppendUint(dst, replicaID, 10)
	return append(dst, '-')
}

// ReplicaDataPrefix returns the Pebble key prefix "c<rangeID>n<replicaID>-"
// used to isolate a replica's non-local data keys from all other replicas.
func ReplicaDataPrefix(rangeID, replicaID uint64) []byte {
	return appendReplicaDataPrefix(make([]byte, 0, 24), rangeID, replicaID)
}

// ReplicaDataKey returns "c<rangeID>n<replicaID>-<logicalKey>".
func ReplicaDataKey(rangeID, replicaID uint64, logicalKey []byte) []byte {
	k := make([]byte, 0, 24+len(logicalKey))
	k = appendReplicaDataPrefix(k, rangeID, replicaID)
	return append(k, logicalKey...)
}

// ParseReplicaDataKey parses a key created by ReplicaDataKey into its range ID,
// replica ID, and logical key. It returns ok=false if key does not have a valid
// canonical "c<rangeID>n<replicaID>-" prefix with positive IDs.
func ParseReplicaDataKey(key []byte) (rangeID, replicaID uint64, logicalKey []byte, ok bool) {
	if len(key) == 0 || key[0] != 'c' {
		return 0, 0, nil, false
	}
	rest := key[1:]
	rangeBytes, rest, found := bytes.Cut(rest, []byte{'n'})
	if !found || len(rangeBytes) == 0 || rangeBytes[0] == '0' {
		return 0, 0, nil, false
	}
	replicaBytes, logical, found := bytes.Cut(rest, []byte{'-'})
	if !found || len(replicaBytes) == 0 || replicaBytes[0] == '0' {
		return 0, 0, nil, false
	}
	rid, err := strconv.ParseUint(string(rangeBytes), 10, 64)
	if err != nil {
		return 0, 0, nil, false
	}
	nid, err := strconv.ParseUint(string(replicaBytes), 10, 64)
	if err != nil {
		return 0, 0, nil, false
	}
	return rid, nid, logical, true
}

// ReplicaDataPrefixBounds returns the exact half-open Pebble bounds
// [c<rangeID>n<replicaID>-, c<rangeID>n<replicaID>.) covering every data key
// belonging to (rangeID, replicaID) without overlapping any other replica ID
// (in ASCII, '-' is 0x2d, '.' is 0x2e, and '0' is 0x30).
func ReplicaDataPrefixBounds(rangeID, replicaID uint64) (lower, upper []byte) {
	lower = ReplicaDataPrefix(rangeID, replicaID)
	upper = bytes.Clone(lower)
	upper[len(upper)-1] = '.'
	return lower, upper
}

// ReplicaDataBounds returns the half-open Pebble bounds for logical span
// [start, end) within (rangeID, replicaID). An empty start begins at the
// replica's prefix; an empty end extends to the end of the replica's prefix.
func ReplicaDataBounds(rangeID, replicaID uint64, start, end []byte) (lower, upper []byte) {
	lower = ReplicaDataKey(rangeID, replicaID, start)
	if len(end) == 0 {
		_, upper = ReplicaDataPrefixBounds(rangeID, replicaID)
	} else {
		upper = ReplicaDataKey(rangeID, replicaID, end)
	}
	return lower, upper
}

// AtimeIndexPrefix is the keyspace of the node-local atime index: one entry
// per file record, sorted by (partition, atime). It is in the unreplicated
// local region, outside every replica's prefix, so it is never part of a
// range.
var AtimeIndexPrefix = []byte{'\x01', 'a', 't', 'i', 'd', 'x', '/'}

// AtimeIndexKey returns AtimeIndexPrefix + partitionID + '/' + atimeUsec
// (8 bytes, big-endian, so byte order is time order) + '/' + fileKey.
func AtimeIndexKey(partitionID string, atimeUsec int64, fileKey []byte) []byte {
	if atimeUsec < 0 {
		// As a uint64, a negative atime would sort last. Sort it first.
		atimeUsec = 0
	}
	k := make([]byte, 0, len(AtimeIndexPrefix)+len(partitionID)+1+8+1+len(fileKey))
	k = append(k, AtimeIndexPrefix...)
	k = append(k, partitionID...)
	k = append(k, '/')
	k = binary.BigEndian.AppendUint64(k, uint64(atimeUsec))
	k = append(k, '/')
	k = append(k, fileKey...)
	return k
}

// ParseAtimeIndexKey is the inverse of AtimeIndexKey. The partition ID must
// not contain '/'.
func ParseAtimeIndexKey(key []byte) (partitionID string, atimeUsec int64, fileKey []byte, err error) {
	rest, ok := bytes.CutPrefix(key, AtimeIndexPrefix)
	if !ok {
		return "", 0, nil, status.InvalidArgumentErrorf("not an atime index key: %q", key)
	}
	part, rest, ok := bytes.Cut(rest, []byte{'/'})
	if !ok || len(rest) < 9 || rest[8] != '/' {
		return "", 0, nil, status.InvalidArgumentErrorf("malformed atime index key: %q", key)
	}
	return string(part), int64(binary.BigEndian.Uint64(rest[:8])), rest[9:], nil
}

// AtimeIndexPartitionRange returns the bounds of a partition's index entries.
func AtimeIndexPartitionRange(partitionID string) ([]byte, []byte) {
	return Range(MakeKey(AtimeIndexPrefix, []byte(partitionID), []byte{'/'}))
}

// AtimeIndexBuiltKey is where a node records that it has built a partition's
// atime index. It sorts before every index entry.
func AtimeIndexBuiltKey(partitionID string) []byte {
	return MakeKey([]byte("\x01atidx-built/"), []byte(partitionID))
}

// PartitionIDFromRangeStart parses the partition ID out of a range descriptor's
// start key. Range data is keyed under "PT<partition_id>/..."; returns "" for
// keys without that prefix (e.g., the meta range).
func PartitionIDFromRangeStart(key []byte) string {
	rest, found := bytes.CutPrefix(key, []byte(filestore.PartitionDirectoryPrefix))
	if !found {
		return ""
	}
	before, _, ok := bytes.Cut(rest, []byte{'/'})
	if !ok {
		return ""
	}
	return string(before)
}

// RangeMetricLabels builds the standard per-range label set used by raft
// metrics (e.g. RaftRangeReplica, RaftBytes, RaftLeases, RaftLeaders,
// RaftProposals), so they can all be sliced by the same dimensions: range,
// nodehost, partition, and zone.
func RangeMetricLabels(rd *rfpb.RangeDescriptor, nhid, zone string) prometheus.Labels {
	partitionID := rd.GetPartitionId()
	if partitionID == "" {
		partitionID = PartitionIDFromRangeStart(rd.GetStart())
	}
	if partitionID == "" {
		if rd.GetRangeId() == 1 {
			partitionID = "meta"
		} else {
			partitionID = "unknown"
		}
	}
	return prometheus.Labels{
		metrics.RaftRangeIDLabel:    strconv.FormatUint(rd.GetRangeId(), 10),
		metrics.RaftNodeHostIDLabel: nhid,
		metrics.PartitionID:         partitionID,
		metrics.ZoneLabel:           zone,
	}
}
