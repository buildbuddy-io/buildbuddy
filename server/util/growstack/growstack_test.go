package growstack_test

import (
	"testing"
	"unsafe"

	"github.com/buildbuddy-io/buildbuddy/server/util/growstack"
	"github.com/stretchr/testify/require"
)

func TestTo16KiB(t *testing.T) {
	// The first case checks that descending this far moves a fresh
	// goroutine's stack, so that the second case means something.
	require.True(t, stackMoves(func() {}))
	require.False(t, stackMoves(growstack.To16KiB))
}

// stackMoves runs setup in a new goroutine and reports whether that
// goroutine's stack moves when it then uses about 11 KiB of it.
func stackMoves(setup func()) bool {
	moved := make(chan bool)
	go func() {
		setup()
		var marker byte
		before := addr(&marker)
		descend(40)
		moved <- addr(&marker) != before
	}()
	return <-moved
}

// descend uses a bit more than 256 bytes of stack per level.
//
//go:noinline
func descend(levels int) {
	var pad [256]byte
	if levels > 0 {
		descend(levels - 1)
	}
	keep(&pad)
}

//go:noinline
func keep(*[256]byte) {}

//go:noinline
func addr(p *byte) uintptr {
	return uintptr(unsafe.Pointer(p))
}
