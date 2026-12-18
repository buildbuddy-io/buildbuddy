//go:build !amd64

package main

import "golang.org/x/sys/unix"

func i386Syscall(nr, a1, a2, a3, a4, a5 uintptr) unix.Errno {
	panic("32-bit x86 system calls are only available on amd64")
}
