// Package growstack grows the calling goroutine's stack ahead of need.
//
// A goroutine starts with a small stack (runtime/metrics
// "/gc/stack/starting-size:bytes", 4 KiB in our apps) and the runtime doubles
// it whenever a function call finds too little room. Each doubling moves the
// stack, which means walking every frame on it to fix up pointers, so its cost
// grows with how deep the goroutine is at that moment. A goroutine that sends
// a gRPC request needs more than 8 KiB, so it pays twice, the second time
// dozens of frames down.
//
// Growing the stack up front costs one move while the goroutine is only a few
// frames deep.
package growstack

// To16KiB grows the calling goroutine's stack to at least 16 KiB.
//
// Call it first thing in a new goroutine: from deeper than about 7 KiB it
// grows the stack to 32 KiB instead. If the stack is already big enough, the
// only cost is zeroing 8 KiB.
//
// This must not be inlined, or the buffer would become part of the caller's
// frame and stay on the stack for as long as the caller runs.
//
//go:noinline
func To16KiB() {
	// When a frame does not fit, the runtime keeps doubling the stack until
	// it does, and moves it once. A frame of half the target size lands on
	// the target from any smaller stack.
	var buf [8 << 10]byte
	keep(&buf)
}

// keep stops the compiler from discarding the buffer. It does not retain the
// pointer, so the buffer stays on the stack.
//
//go:noinline
func keep(*[8 << 10]byte) {}
