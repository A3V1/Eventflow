//go:build !windows

package flow

import "net"

func listenHTTP(addr string, _ bool) (net.Listener, error) {
	return net.Listen("tcp", addr)
}
