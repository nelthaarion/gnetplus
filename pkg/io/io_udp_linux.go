//go:build linux

package io

import (
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// RecvfromNB performs a non-blocking recvfrom(2) via RawSyscall6 into p and rsa
// with zero heap allocations. rsaLen is populated with the source sockaddr size.
// It must only be used with O_NONBLOCK socket descriptors.
func RecvfromNB(fd int, p []byte, rsa *unix.RawSockaddrAny) (n int, rsaLen uint32, err error) {
	ptr := unsafe.Pointer(&_zero)
	if len(p) > 0 {
		ptr = unsafe.Pointer(&p[0])
	}
	rsaLen = unix.SizeofSockaddrAny
	r, _, e := unix.RawSyscall6(
		unix.SYS_RECVFROM,
		uintptr(fd),
		uintptr(ptr),
		uintptr(len(p)),
		0,
		uintptr(unsafe.Pointer(rsa)),
		uintptr(unsafe.Pointer(&rsaLen)),
	)
	runtime.KeepAlive(p)
	runtime.KeepAlive(rsa)
	if e != 0 {
		return -1, 0, errnoErr(e)
	}
	return int(r), rsaLen, nil
}
