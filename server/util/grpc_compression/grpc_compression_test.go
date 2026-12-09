package grpc_compression

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSelectCompressor(t *testing.T) {
	require.Equal(t, "zstd", selectCompressor([]string{"gzip", "zstd"}))
	require.Equal(t, "gzip", selectCompressor([]string{"deflate", "gzip"}))
	require.Equal(t, "", selectCompressor([]string{"deflate"}))
	require.Equal(t, "", selectCompressor(nil))
}
