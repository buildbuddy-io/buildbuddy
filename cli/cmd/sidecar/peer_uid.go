package sidecar

import (
	"fmt"
	"net"
)

// controlUnixConn calls f with the file descriptor of a unix socket connection.
func controlUnixConn(conn net.Conn, f func(fd int) error) error {
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return fmt.Errorf("not a unix socket connection: %T", conn)
	}
	rawConn, err := unixConn.SyscallConn()
	if err != nil {
		return err
	}
	var fErr error
	if err := rawConn.Control(func(fd uintptr) { fErr = f(int(fd)) }); err != nil {
		return err
	}
	return fErr
}
