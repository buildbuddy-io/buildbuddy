package main

import (
	"fmt"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

const (
	// System call numbers of the 32-bit x86 ABI.
	i386SysSocketcall = 102
	i386SysSetsockopt = 366
	// socketcall's number for setsockopt.
	socketcallSetsockopt = 14
)

func tcpSocket() uintptr {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		panic(err)
	}
	return uintptr(fd)
}

func main() {
	// Invalid arguments make allowed calls return EINVAL without creating a
	// process or namespace, even on hosts that disable user namespaces.
	var errno unix.Errno
	switch os.Args[1] {
	case "clone":
		flags, stack := uintptr(unix.CLONE_NEWUSER|unix.CLONE_FS), uintptr(0)
		if runtime.GOARCH == "s390x" {
			flags, stack = stack, flags
		}
		_, _, errno = unix.RawSyscall6(unix.SYS_CLONE, flags, stack, 0, 0, 0, 0)
	case "clone3":
		_, _, errno = unix.Syscall(unix.SYS_CLONE3, 0, 0, 0)
	case "unshare":
		_, _, errno = unix.Syscall(unix.SYS_UNSHARE, unix.CLONE_NEWUSER|1, 0, 0)
	case "setsockopt_tcp_ulp":
		// An empty option value makes an allowed call return EINVAL without
		// attaching a protocol, whichever protocols the kernel has.
		_, _, errno = unix.Syscall6(unix.SYS_SETSOCKOPT, tcpSocket(), unix.SOL_TCP, unix.TCP_ULP, 0, 0, 0)
	case "setsockopt_tcp_ulp_high_bits":
		// The kernel reads the level and the option name as 32-bit values,
		// so to the kernel this is the same call as the one above.
		high := uintptr(1)
		high <<= 32
		_, _, errno = unix.Syscall6(unix.SYS_SETSOCKOPT, tcpSocket(), high|unix.SOL_TCP, high|unix.TCP_ULP, 0, 0, 0)
	case "setsockopt_so_reuseaddr":
		if err := unix.SetsockoptInt(int(tcpSocket()), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			errno = err.(unix.Errno)
		}
	case "setsockopt_tcp_nodelay":
		// The same level as TCP_ULP with a different option.
		if err := unix.SetsockoptInt(int(tcpSocket()), unix.SOL_TCP, unix.TCP_NODELAY, 1); err != nil {
			errno = err.(unix.Errno)
		}
	case "setsockopt_sol_socket_option_31":
		// The same option number as TCP_ULP at a different level, where it
		// cannot be set: an allowed call returns ENOPROTOOPT.
		if err := unix.SetsockoptInt(int(tcpSocket()), unix.SOL_SOCKET, unix.TCP_ULP, 1); err != nil {
			errno = err.(unix.Errno)
		}
	case "i386_setsockopt_tcp_ulp":
		errno = i386Syscall(i386SysSetsockopt, tcpSocket(), unix.SOL_TCP, unix.TCP_ULP, 0, 0)
	case "i386_socketcall_setsockopt":
		// A null argument block makes an allowed call return EFAULT.
		errno = i386Syscall(i386SysSocketcall, socketcallSetsockopt, 0, 0, 0, 0)
	default:
		panic("unknown syscall")
	}
	fmt.Printf("errno=%d\n", errno)
	os.Exit(int(errno))
}
