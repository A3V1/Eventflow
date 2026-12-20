package flow

import (
	"net"
	"net/netip"
	"os"

	"golang.org/x/sys/windows"
)

func listenHTTP(addr string, gateway bool) (net.Listener, error) {
	// Only the native IPv4 loopback gateway needs the enlarged accept queue.
	// Leave wildcard, hostname, IPv6 and worker bindings to net.Listen.
	ap, err := netip.ParseAddrPort(addr)
	if !gateway || err != nil || !ap.Addr().Is4() || !ap.Addr().IsLoopback() {
		return net.Listen("tcp", addr)
	}
	fd, err := windows.WSASocket(windows.AF_INET, windows.SOCK_STREAM, windows.IPPROTO_TCP,
		nil, 0, windows.WSA_FLAG_OVERLAPPED|windows.WSA_FLAG_NO_HANDLE_INHERIT)
	if err != nil {
		return nil, err
	}
	if err := windows.Bind(fd, &windows.SockaddrInet4{Addr: ap.Addr().As4(), Port: int(ap.Port())}); err != nil {
		windows.Closesocket(fd)
		return nil, err
	}
	// Winsock SOMAXCONN_HINT(4096). The backlog must be set on the first
	// listen call. It does not change the HTTP handler's admission limit.
	if err := windows.Listen(fd, -4096); err != nil {
		windows.Closesocket(fd)
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "gateway")
	defer f.Close()
	return net.FileListener(f)
}
