//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package gnetplus

import "github.com/nelthaarion/gnetplus/v2/pkg/netpoll"

type udpScratch struct{}

func (el *eventloop) readUDP(fd int, _ netpoll.IOEvent, _ netpoll.IOFlags) error {
	return el.readUDPLegacy(fd)
}
