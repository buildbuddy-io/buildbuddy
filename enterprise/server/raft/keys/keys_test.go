package keys_test

import (
	"bytes"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAtimeIndexKey(t *testing.T) {
	fileKey := []byte("PTfoo/GR00000000000000000123/abcd/1/cas/v7")

	// Round trip.
	k := keys.AtimeIndexKey("foo", 12345678, fileKey)
	part, atime, fk, err := keys.ParseAtimeIndexKey(k)
	require.NoError(t, err)
	assert.Equal(t, "foo", part)
	assert.Equal(t, int64(12345678), atime)
	assert.Equal(t, fileKey, fk)

	// Byte order is atime order, even when the atime bytes contain '/'.
	older := keys.AtimeIndexKey("foo", 0x2f2f2f, fileKey)
	newer := keys.AtimeIndexKey("foo", 0x2f2f2f+1, fileKey)
	assert.Negative(t, bytes.Compare(older, newer))
	part, atime, fk, err = keys.ParseAtimeIndexKey(older)
	require.NoError(t, err)
	assert.Equal(t, "foo", part)
	assert.Equal(t, int64(0x2f2f2f), atime)
	assert.Equal(t, fileKey, fk)

	// Partition bounds include the partition's entries and exclude others',
	// including a partition whose ID extends this one's.
	start, end := keys.AtimeIndexPartitionRange("foo")
	assert.True(t, bytes.Compare(start, k) <= 0 && bytes.Compare(k, end) < 0)
	other := keys.AtimeIndexKey("fop", 12345678, fileKey)
	assert.False(t, bytes.Compare(start, other) <= 0 && bytes.Compare(other, end) < 0)
	ext := keys.AtimeIndexKey("foobar", 12345678, fileKey)
	assert.False(t, bytes.Compare(start, ext) <= 0 && bytes.Compare(ext, end) < 0)

	// A negative atime is clamped to zero, so it sorts first.
	neg := keys.AtimeIndexKey("foo", -5, fileKey)
	part, atime, fk, err = keys.ParseAtimeIndexKey(neg)
	require.NoError(t, err)
	assert.Equal(t, "foo", part)
	assert.Equal(t, int64(0), atime)
	assert.Equal(t, fileKey, fk)
	assert.Negative(t, bytes.Compare(neg, older), "clamped entry must sort first")
	assert.True(t, bytes.Compare(start, neg) <= 0 && bytes.Compare(neg, end) < 0)

	// Non-index keys don't parse.
	_, _, _, err = keys.ParseAtimeIndexKey([]byte("PTfoo/abcd"))
	assert.Error(t, err)
}

func TestPartitionIDFromRangeStart(t *testing.T) {
	cases := []struct {
		name string
		key  string
		want string
	}{
		{"with_partition", "PTfoo/abc123", "foo"},
		{"empty_partition_segment", "PT/abc", ""},
		{"no_slash_after_prefix", "PTfoo", ""},
		{"missing_prefix", "abc/def", ""},
		{"meta_range_prefix", "\x02somekey", ""},
		{"empty", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := keys.PartitionIDFromRangeStart([]byte(tc.key))
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestReplicaDataKey(t *testing.T) {
	logical := []byte("PTfoo/GR00000000000000000123/abcd-ef/n1/cas/v7")

	assert.Equal(t, []byte("c2n1-"), keys.ReplicaDataPrefix(2, 1))

	k := keys.ReplicaDataKey(2, 1, logical)
	assert.Equal(t, append([]byte("c2n1-"), logical...), k)

	// Round trip, including logical keys containing 'n' and '-'.
	rid, nid, gotLogical, ok := keys.ParseReplicaDataKey(k)
	require.True(t, ok)
	assert.Equal(t, uint64(2), rid)
	assert.Equal(t, uint64(1), nid)
	assert.Equal(t, logical, gotLogical)

	// Empty logical key round trip.
	emptyKey := keys.ReplicaDataKey(10, 3, nil)
	rid, nid, gotLogical, ok = keys.ParseReplicaDataKey(emptyKey)
	require.True(t, ok)
	assert.Equal(t, uint64(10), rid)
	assert.Equal(t, uint64(3), nid)
	assert.Empty(t, gotLogical)

	// Logical keys starting with digits do not collide across IDs.
	k2 := keys.ReplicaDataKey(2, 1, []byte("0foo"))
	k20 := keys.ReplicaDataKey(2, 10, []byte("foo"))
	assert.NotEqual(t, k2, k20)
	rid, nid, gotLogical, ok = keys.ParseReplicaDataKey(k2)
	require.True(t, ok)
	assert.Equal(t, uint64(2), rid)
	assert.Equal(t, uint64(1), nid)
	assert.Equal(t, []byte("0foo"), gotLogical)

	// AtimeIndexKey round trip with a replica-prefixed data key.
	atimeKey := keys.AtimeIndexKey("foo", 987654321, k)
	part, atime, objectKey, err := keys.ParseAtimeIndexKey(atimeKey)
	require.NoError(t, err)
	assert.Equal(t, "foo", part)
	assert.Equal(t, int64(987654321), atime)
	assert.Equal(t, k, objectKey)
	rid, nid, gotLogical, ok = keys.ParseReplicaDataKey(objectKey)
	require.True(t, ok)
	assert.Equal(t, uint64(2), rid)
	assert.Equal(t, uint64(1), nid)
	assert.Equal(t, logical, gotLogical)
}

func TestParseReplicaDataKeyInvalid(t *testing.T) {
	invalid := []string{
		"",
		"PTfoo/abc",
		"\x01c2n1-\x01range",
		"c",
		"c2",
		"c2n",
		"c2n1",
		"cn1-foo",
		"c2n-foo",
		"c0n1-foo",
		"c2n0-foo",
		"c02n1-foo",
		"c2n01-foo",
		"c-1n1-foo",
		"c2n-1-foo",
		"cabcn1-foo",
		"c2nabc-foo",
		"c99999999999999999999999999n1-foo",
		"c2n99999999999999999999999999-foo",
	}
	for _, s := range invalid {
		t.Run(s, func(t *testing.T) {
			_, _, _, ok := keys.ParseReplicaDataKey([]byte(s))
			assert.False(t, ok, "expected %q to fail parsing", s)
		})
	}
}

func TestReplicaDataBounds(t *testing.T) {
	inRange := func(k, lower, upper []byte) bool {
		return bytes.Compare(lower, k) <= 0 && bytes.Compare(k, upper) < 0
	}

	// Prefix bounds include empty, \x00, normal, and \xff logical keys for
	// (2, 1), and exclude (2, 10), (20, 1), (2, 2), and local keys.
	lower, upper := keys.ReplicaDataPrefixBounds(2, 1)
	assert.Equal(t, []byte("c2n1-"), lower)
	assert.Equal(t, []byte("c2n1."), upper)

	for _, included := range [][]byte{
		keys.ReplicaDataKey(2, 1, nil),
		keys.ReplicaDataKey(2, 1, []byte{0x00}),
		keys.ReplicaDataKey(2, 1, []byte("0foo")),
		keys.ReplicaDataKey(2, 1, []byte("PTfoo/bar")),
		keys.ReplicaDataKey(2, 1, []byte{0xff, 0xff}),
	} {
		assert.True(t, inRange(included, lower, upper), "expected %q in [%q, %q)", included, lower, upper)
	}
	for _, excluded := range [][]byte{
		keys.ReplicaDataKey(2, 10, []byte("foo")),
		keys.ReplicaDataKey(20, 1, []byte("foo")),
		keys.ReplicaDataKey(2, 2, []byte("foo")),
		keys.ReplicaDataKey(1, 1, []byte("foo")),
		[]byte("\x01c2n1-\x01range"),
	} {
		assert.False(t, inRange(excluded, lower, upper), "expected %q not in [%q, %q)", excluded, lower, upper)
	}

	// Sub-range bounds preserve logical ordering.
	subLower, subUpper := keys.ReplicaDataBounds(2, 1, []byte("PTfoo/b"), []byte("PTfoo/m"))
	assert.True(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/b")), subLower, subUpper))
	assert.True(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/g")), subLower, subUpper))
	assert.False(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/a")), subLower, subUpper))
	assert.False(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/m")), subLower, subUpper))
	assert.False(t, inRange(keys.ReplicaDataKey(2, 2, []byte("PTfoo/g")), subLower, subUpper))

	// Open start / open end bounds fall back to prefix bounds.
	openLower, openUpper := keys.ReplicaDataBounds(2, 1, nil, nil)
	assert.Equal(t, lower, openLower)
	assert.Equal(t, upper, openUpper)

	halfOpenLower, halfOpenUpper := keys.ReplicaDataBounds(2, 1, []byte("PTfoo/m"), nil)
	assert.True(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/m")), halfOpenLower, halfOpenUpper))
	assert.True(t, inRange(keys.ReplicaDataKey(2, 1, []byte{0xff}), halfOpenLower, halfOpenUpper))
	assert.False(t, inRange(keys.ReplicaDataKey(2, 1, []byte("PTfoo/a")), halfOpenLower, halfOpenUpper))
	assert.False(t, inRange(keys.ReplicaDataKey(2, 10, []byte("PTfoo/m")), halfOpenLower, halfOpenUpper))
}
