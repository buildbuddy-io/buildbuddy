package main

import "golang.org/x/sys/unix"

// int80 makes a system call through the 32-bit x86 entry point, which the
// kernel also serves to 64-bit processes, and returns the kernel's result.
func int80(nr, a1, a2, a3, a4, a5 uintptr) uintptr

// i386Syscall makes a system call of the 32-bit x86 ABI. Seccomp sees it the
// same way as a call made by a 32-bit program.
func i386Syscall(nr, a1, a2, a3, a4, a5 uintptr) unix.Errno {
	if r := int32(int80(nr, a1, a2, a3, a4, a5)); r < 0 && r > -4096 {
		return unix.Errno(-r)
	}
	return 0
}
