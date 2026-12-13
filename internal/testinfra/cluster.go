// Package testinfra supplies protocol-compatible brokers for tests and the
// standalone demo. The distributed executable always connects to real services.
package testinfra

import (
	"net"
	"time"

	"eventflow/internal/flow"
	"github.com/alicebob/miniredis/v2"
	"github.com/twmb/franz-go/pkg/kfake"
)

func Kafka() (*kfake.Cluster, error) {
	options := []kfake.Opt{
		kfake.NumBrokers(1), kfake.SeedTopics(4, flow.Topics()...),
		kfake.ListenFn(func(network, address string) (net.Listener, error) {
			return net.Listen("tcp4", "127.0.0.1:0")
		}),
	}
	return kfake.NewCluster(options...)
}

func Redis() (*miniredis.Miniredis, func(), error) {
	r, err := miniredis.Run()
	if err != nil {
		return nil, nil, err
	}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				r.FastForward(100 * time.Millisecond)
			}
		}
	}()
	return r, func() { close(done); r.Close() }, nil
}
