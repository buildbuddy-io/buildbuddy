package content_addressable_storage_server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSeenFilter(t *testing.T) {
	var f seenFilter
	now := time.Now()

	assert.False(t, f.checkAndAdd(now, "a"))
	assert.True(t, f.checkAndAdd(now, "a"))
	assert.False(t, f.checkAndAdd(now, "b"))

	// Keys survive one rotation, and re-adding keeps them in the current filter.
	now = now.Add(seenFilterRotation)
	assert.True(t, f.checkAndAdd(now, "a"))
	now = now.Add(seenFilterRotation)
	assert.True(t, f.checkAndAdd(now, "a"))
	// "b" was only in the filter that has now been dropped.
	assert.False(t, f.checkAndAdd(now, "b"))
}

func TestSeenFilterForgetsAfterTwoRotations(t *testing.T) {
	var f seenFilter
	now := time.Now()
	assert.False(t, f.checkAndAdd(now, "a"))
	now = now.Add(2 * seenFilterRotation)
	assert.False(t, f.checkAndAdd(now, "a"))
}
