package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// Records polled but not handed to the reader when it cancels must stay for
// the group's next consumer, and consume ops share one group member.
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
	n := len(f.groups)
	f.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d group members for one (topic, group), want 1", n)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if f.groups != nil {
		t.Fatal("Close kept group members")
	}
}

// Concurrent consume ops on one group share its member: between them they
// get every record exactly once, and an op that ends on an idle topic has
// its channel closed at once.
func TestFranzSharedGroupMember(t *testing.T) {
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

	idle, idleCancel := context.WithCancel(ctx)
	ch, err := b.Consume(idle, "orders", "g")
	if err != nil {
		t.Fatal(err)
	}
	idleCancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("record on an empty topic")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("an ended op's channel stayed open on an idle topic")
	}

	const ops, each = 4, 5
	for i := range ops * each {
		if _, err := b.Produce(ctx, Record{Topic: "orders", Value: []byte{byte('A' + i)}}); err != nil {
			t.Fatal(err)
		}
	}
	got := make(chan string, ops*each)
	done := make(chan struct{})
	for range ops {
		go func() {
			defer func() { done <- struct{}{} }()
			octx, ocancel := context.WithCancel(ctx)
			defer ocancel()
			ch, err := b.Consume(octx, "orders", "g")
			if err != nil {
				t.Error(err)
				return
			}
			for range each {
				select {
				case r := <-ch:
					got <- string(r.Value)
				case <-ctx.Done():
					t.Error("timed out")
					return
				}
			}
		}()
	}
	for range ops {
		<-done
	}
	close(got)
	seen := map[string]bool{}
	for v := range got {
		if seen[v] {
			t.Fatalf("record %s delivered twice", v)
		}
		seen[v] = true
	}
	if len(seen) != ops*each {
		t.Fatalf("got %d distinct records, want %d", len(seen), ops*each)
	}
	if n := len(b.(*franzBroker).groups); n != 1 {
		t.Fatalf("%d group members, want 1", n)
	}
}
