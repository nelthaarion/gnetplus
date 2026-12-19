//go:build linux

package gnetplus

import (
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

type borrowedUDPTestHandler struct {
	BuiltinEventEngine
	handle func(Conn) Action
}

func (h borrowedUDPTestHandler) OnBorrowedDatagram(c Conn) Action { return h.handle(c) }

func TestBorrowedUDPBatchAndAddressLifetime(t *testing.T) {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	sa, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: sa.(*unix.SockaddrInet4).Port}
	var clients [2]*net.UDPConn
	for i, payload := range [][]byte{nil, {1}} {
		c, err := net.DialUDP("udp4", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		clients[i] = c
		if _, err := c.Write(payload); err != nil {
			t.Fatal(err)
		}
	}

	var retained [2]*net.UDPAddr
	n := 0
	el := &eventloop{listeners: map[int]*listener{fd: {addr: addr}}, buffer: make([]byte, 64)}
	el.udpScratch.probeCount = 7 // sample the receive queue on this wakeup
	el.eventHandler = &borrowedUDPTestHandler{handle: func(c Conn) Action {
		if n >= len(retained) {
			t.Fatal("unexpected extra datagram")
		}
		if c.Context() != nil || c.SafeContext() != nil {
			t.Fatal("datagram inherited callback state")
		}
		p, err := c.Next(-1)
		if err != nil || len(p) != n || (n == 1 && p[0] != 1) {
			t.Fatalf("datagram %d: payload=%v, err=%v", n, p, err)
		}
		want := clients[n].LocalAddr().(*net.UDPAddr).AddrPort()
		if got := c.(*conn).RemoteAddrPort(); got.Addr().Unmap() != want.Addr().Unmap() || got.Port() != want.Port() {
			t.Fatalf("peer = %v, want %v", got, want)
		}
		retained[n] = c.RemoteAddr().(*net.UDPAddr)
		c.SetContext(n)
		c.SetSafeContext(n)
		n++
		return None
	}}
	if err := el.readUDP(fd, 0, 0); err != nil {
		t.Fatal(err)
	}
	if n != len(retained) {
		t.Fatalf("delivered %d datagrams, want %d", n, len(retained))
	}
	for i, a := range retained {
		want := clients[i].LocalAddr().(*net.UDPAddr).AddrPort()
		if got := a.AddrPort(); got.Addr().Unmap() != want.Addr().Unmap() || got.Port() != want.Port() {
			t.Fatalf("retained address %d changed to %v", i, a)
		}
	}
}
