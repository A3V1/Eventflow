package flow

import (
	"net"
	"testing"
	"time"
)

func TestGatewayListener(t *testing.T) {
	ln, err := listenHTTP("127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()
	if other, err := listenHTTP(addr, true); err == nil {
		other.Close()
		t.Fatal("a second listener took an active gateway port")
	}
	client, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}
