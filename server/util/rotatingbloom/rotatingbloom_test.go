package rotatingbloom_test

import (
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/rotatingbloom"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
)

const rotation = 30 * time.Minute

func newFilter(capacity int) (*rotatingbloom.Filter, *clockwork.FakeClock, *[]bool) {
	clock := clockwork.NewFakeClock()
	var rotations []bool
	f := rotatingbloom.New(clock, rotatingbloom.Options{
		Bits:     1 << 16,
		Hashes:   4,
		Rotation: rotation,
		Capacity: capacity,
		OnRotate: func(full bool) { rotations = append(rotations, full) },
	})
	return f, clock, &rotations
}

func TestTestAndAdd(t *testing.T) {
	f, _, rotations := newFilter(100)
	assert.False(t, f.TestAndAdd([]byte("a")))
	assert.True(t, f.TestAndAdd([]byte("a")))
	assert.False(t, f.TestAndAdd([]byte("b")))
	assert.Empty(t, *rotations)
}

func TestRotation(t *testing.T) {
	f, clock, rotations := newFilter(100)
	f.TestAndAdd([]byte("a"))
	f.TestAndAdd([]byte("b"))

	// Keys survive one rotation, and re-adding keeps them current.
	clock.Advance(rotation)
	assert.True(t, f.TestAndAdd([]byte("a")))
	clock.Advance(rotation)
	assert.True(t, f.TestAndAdd([]byte("a")))
	assert.False(t, f.TestAndAdd([]byte("b")), "b was added two rotations ago")
	assert.Equal(t, []bool{false, false}, *rotations)
}

func TestForgetsEverythingAfterTwoRotations(t *testing.T) {
	f, clock, _ := newFilter(100)
	f.TestAndAdd([]byte("a"))
	clock.Advance(2 * rotation)
	assert.False(t, f.TestAndAdd([]byte("a")))
}

func TestRepeatedKeysDoNotCountTowardCapacity(t *testing.T) {
	f, _, rotations := newFilter(3)
	f.TestAndAdd([]byte("a"))
	f.TestAndAdd([]byte("b"))
	for range 10 {
		f.TestAndAdd([]byte("b"))
	}
	assert.True(t, f.TestAndAdd([]byte("a")))
	assert.Empty(t, *rotations)
}

func TestRotatesEarlyWhenFull(t *testing.T) {
	f, _, rotations := newFilter(2)
	f.TestAndAdd([]byte("a"))
	f.TestAndAdd([]byte("b"))
	assert.Empty(t, *rotations)

	// The filter is full, so adding c rotates first; a is still remembered.
	assert.False(t, f.TestAndAdd([]byte("c")))
	assert.True(t, f.TestAndAdd([]byte("a")))
	assert.Equal(t, []bool{true}, *rotations)

	// c and a filled the new filter, so adding d rotates again and b, which
	// was only in the oldest filter, is forgotten.
	assert.False(t, f.TestAndAdd([]byte("d")))
	assert.False(t, f.TestAndAdd([]byte("b")))
	assert.Equal(t, []bool{true, true}, *rotations)
}
