//go:build linux

package gnetplus

import (
	"encoding/binary"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/nelthaarion/gnetplus/v2/internal/gfd"
	errorx "github.com/nelthaarion/gnetplus/v2/pkg/errors"
	gio "github.com/nelthaarion/gnetplus/v2/pkg/io"
	"github.com/nelthaarion/gnetplus/v2/pkg/netpoll"
)

// maxUDPReadPerEvent bounds how many datagrams readUDP drains per epoll wakeup
// before returning to the poller so a UDP burst cannot starve other descriptors.
const maxUDPReadPerEvent = 64

// udpScratch holds reusable per-eventloop storage for stateless UDP datagrams,
// eliminating per-datagram conn, RawSockaddrAny, and SockaddrInet4/6 heap
// allocations. RemoteAddr() is materialized lazily on demand so callers that
// retain the returned net.Addr remain safe while callers using RemoteAddrPort()
// pay zero allocations.
type udpScratch struct {
	c          conn
	rsa        unix.RawSockaddrAny
	sa4        unix.SockaddrInet4
	sa6        unix.SockaddrInet6
	burst      bool
	probeCount uint32
}

func (el *eventloop) readUDP(fd int, _ netpoll.IOEvent, _ netpoll.IOFlags) error {
	ln, isListener := el.listeners[fd]
	handler, borrowed := el.eventHandler.(BorrowedDatagramHandler)
	if !isListener || !borrowed {
		return el.readUDPLegacy(fd)
	}
	sc := &el.udpScratch
	for i := 0; i < maxUDPReadPerEvent; i++ {
		n, _, err := gio.RecvfromNB(fd, el.buffer, &sc.rsa)
		if err != nil {
			if err == unix.EAGAIN {
				if i <= 1 {
					sc.burst = false
				}
				return nil
			}
			if err == unix.EINTR {
				continue
			}
			return fmt.Errorf("failed to read UDP packet from fd=%d in event-loop(%d), %v",
				fd, el.idx, os.NewSyscallError("recvfrom", err))
		}
		c := &sc.c
		c.fd = fd
		c.proto = "udp"
		c.gfd = gfd.NewGFDWithSeq(fd, el.idx, 0, 0, &el.gfdSeq)
		c.loop = el
		c.localAddr = ln.addr
		c.remoteAddr = nil
		c.isDatagram = true
		c.borrowedDatagram = true
		c.ctx = nil
		c.buffer = el.buffer[:n]
		switch sc.rsa.Addr.Family {
		case unix.AF_INET:
			pp := (*unix.RawSockaddrInet4)(unsafe.Pointer(&sc.rsa))
			sc.sa4.Port = int(binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&pp.Port))[:]))
			sc.sa4.Addr = pp.Addr
			c.remote = &sc.sa4
		case unix.AF_INET6:
			pp := (*unix.RawSockaddrInet6)(unsafe.Pointer(&sc.rsa))
			sc.sa6.Port = int(binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&pp.Port))[:]))
			sc.sa6.ZoneId = pp.Scope_id
			sc.sa6.Addr = pp.Addr
			c.remote = &sc.sa6
		default:
			c.remote = nil
		}
		action := handler.OnBorrowedDatagram(c)
		// Clean up scratch state without allocating; release only if user touched peek/cache/safeCtx.
		c.ctx = nil
		c.buffer = nil
		c.localAddr = nil
		c.remoteAddr = nil
		c.remote = nil
		if len(c.cache) > 0 || len(c.peekCaches) > 0 || c.safeCtx.Load() != nil {
			c.release()
		}
		if action == Shutdown {
			return errorx.ErrEngineShutdown
		}
		// Adaptive batching: on a single-packet exchange, avoid issuing a
		// guaranteed EAGAIN recvfrom(2) right after the first packet unless
		// the socket was previously receiving bursts. Instead, only probe
		// beyond the first datagram if we already saw back-to-back packets
		// or every few wakeups.
		if i == 0 && !sc.burst {
			sc.probeCount++
			if sc.probeCount&7 != 0 {
				return nil
			}
		}
		if i == 1 {
			sc.burst = true
		}
	}
	return nil
}
