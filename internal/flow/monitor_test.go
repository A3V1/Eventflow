package flow

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// An inactive group must remain observable, including a partition on which
// that group has never committed. No consumer is running during this test.
func TestConsumerLag(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	broker, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, Topics()...))
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	group := consumerGroup("ingestion")
	check := func(want0, want1 int64) {
		t.Helper()
		samples, err := readLag(ctx, admin)
		if err != nil {
			t.Fatal(err)
		}
		if len(samples) != 2*len(Consumers) {
			t.Fatalf("unexpected partitions: %v", samples)
		}
		for _, sample := range samples {
			var want int64
			if sample.group == group {
				if sample.topic != rawTopic {
					t.Fatalf("wrong topic: %v", sample)
				}
				want = [2]int64{want0, want1}[sample.partition]
			}
			if sample.lag != want {
				t.Fatalf("lag sample %+v, want %d", sample, want)
			}
		}
	}

	check(0, 0)
	for _, p := range []int32{0, 0, 1} {
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: rawTopic, Partition: p, Value: []byte("test")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	check(2, 1)
	var commits kadm.Offsets
	commits.AddOffset(rawTopic, 0, 1, -1)
	if err := admin.CommitAllOffsets(ctx, group, commits); err != nil {
		t.Fatal(err)
	}
	check(1, 1)
	commits.AddOffset(rawTopic, 0, 2, -1)
	commits.AddOffset(rawTopic, 1, 1, -1)
	if err := admin.CommitAllOffsets(ctx, group, commits); err != nil {
		t.Fatal(err)
	}
	check(0, 0)
	cancel()
	if _, err := readLag(ctx, admin); err == nil {
		t.Fatal("cancelled collection reported healthy lag")
	}
}
