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
	assert.False(t, f.TestAndAdd("p", "a"))
	assert.True(t, f.TestAndAdd("p", "a"))
	assert.False(t, f.TestAndAdd("p", "b"))
	assert.False(t, f.TestAndAdd("q", "a"), "the prefix is part of the key")
	assert.Empty(t, *rotations)
}

func TestRotation(t *testing.T) {
	f, clock, rotations := newFilter(100)
	f.TestAndAdd("", "a")
	f.TestAndAdd("", "b")

	// Keys survive one rotation, and re-adding keeps them current.
	clock.Advance(rotation)
	assert.True(t, f.TestAndAdd("", "a"))
	clock.Advance(rotation)
	assert.True(t, f.TestAndAdd("", "a"))
	assert.False(t, f.TestAndAdd("", "b"), "b was added two rotations ago")
	assert.Equal(t, []bool{false, false}, *rotations)
}

func TestForgetsEverythingAfterTwoRotations(t *testing.T) {
	f, clock, _ := newFilter(100)
	f.TestAndAdd("", "a")
	clock.Advance(2 * rotation)
	assert.False(t, f.TestAndAdd("", "a"))
}

func TestRepeatedKeysDoNotCountTowardCapacity(t *testing.T) {
	f, _, rotations := newFilter(3)
	f.TestAndAdd("", "a")
	f.TestAndAdd("", "b")
	for range 10 {
		f.TestAndAdd("", "b")
	}
	assert.True(t, f.TestAndAdd("", "a"))
	assert.Empty(t, *rotations)
}

func TestRotatesEarlyWhenFull(t *testing.T) {
	f, _, rotations := newFilter(2)
	f.TestAndAdd("", "a")
	f.TestAndAdd("", "b")
	assert.Empty(t, *rotations)

	// The filter is full, so adding c rotates first; a is still remembered.
	assert.False(t, f.TestAndAdd("", "c"))
	assert.True(t, f.TestAndAdd("", "a"))
	assert.Equal(t, []bool{true}, *rotations)

	// c and a filled the new filter, so adding d rotates again and b, which
	// was only in the oldest filter, is forgotten.
	assert.False(t, f.TestAndAdd("", "d"))
	assert.False(t, f.TestAndAdd("", "b"))
	assert.Equal(t, []bool{true, true}, *rotations)
}
