//go:build darwin && !ios

package fastcopy

import (
	"errors"
	"flag"

	"golang.org/x/sys/unix"
)

var localCacheUseHardlinks = flag.Bool("executor.local_cache_use_hardlinks", false, "If true, use hardlinks instead of copy-on-write clones")

func Clone(source, destination string) error {
	if err := unix.Clonefile(source, destination, unix.CLONE_NOFOLLOW); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	return nil
}

// Reflink makes destination a copy-on-write clone of source, so that writing
// to either file doesn't change the other. On macOS it's the same as Clone,
// which returns an error if the filesystem doesn't support clones.
func Reflink(source, destination string) error {
	return Clone(source, destination)
}

func FastCopy(source, destination string) error {
	if *localCacheUseHardlinks {
		if err := unix.Linkat(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, 0); err != nil && !errors.Is(err, unix.EEXIST) {
			return err
		}
		return nil
	}
	return Clone(source, destination)
}

// CloneHardLinks returns whether Clone hard-links the source rather than
// making a copy.
func CloneHardLinks() bool {
	return false
}

// FastCopyHardLinks returns whether FastCopy hard-links the source rather
// than making a copy.
func FastCopyHardLinks() bool {
	return *localCacheUseHardlinks
}
