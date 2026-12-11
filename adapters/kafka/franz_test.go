package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// Records polled but not handed to the reader when it cancels must stay for
// the group's next consumer, and an ended consumer must not linger.
func TestFranzCommitsOnlyDeliveredRecords(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	b, err := NewFranz(cluster.ListenAddrs(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, v := range []string{"a", "b", "c"} {
		if _, err := b.Produce(ctx, Record{Topic: "orders", Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}

	read := func(n int) []string {
		t.Helper()
		cctx, ccancel := context.WithCancel(ctx)
		ch, err := b.Consume(cctx, "orders", "g")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for len(got) < n {
			select {
			case r := <-ch:
				got = append(got, string(r.Value))
			case <-ctx.Done():
				t.Fatalf("timed out after %v", got)
			}
		}
		ccancel()
		for range ch { // wait for the poll loop to commit and exit
		}
		return got
	}
	if got := read(1); got[0] != "a" {
		t.Fatalf("first read %v", got)
	}
	if got := read(2); got[0] != "b" || got[1] != "c" {
		t.Fatalf("records polled but not delivered were committed: second read %v", got)
	}
	f := b.(*franzBroker)
	f.mu.Lock()
	n := len(f.cons)
	f.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d ended consumers still tracked", n)
	}
}
