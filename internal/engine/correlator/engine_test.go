package correlator

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestDeliverThenAwaitCopiesBytes(t *testing.T) {
	e := New()
	payload := []byte("hello")
	if !e.Deliver("k", payload) {
		t.Fatal("Deliver rejected a key")
	}
	payload[0] = 'H'
	got, err := e.Await(context.Background(), "k", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello" {
		t.Fatalf("payload = %q, want hello", got)
	}
	st := e.Stats()
	if st.Delivered != 1 || st.Matched != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestAwaitThenDeliver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New()
		ch := make(chan result, 1)
		go func() {
			p, err := e.Await(context.Background(), "k", time.Second)
			ch <- result{p, err}
		}()
		waitForWaiters(t, e, "k", 1)
		if !e.Deliver("k", []byte("pong")) {
			t.Fatal("Deliver rejected a key")
		}
		res := <-ch
		if res.err != nil {
			t.Fatal(res.err)
		}
		if string(res.p) != "pong" {
			t.Fatalf("payload = %q, want pong", res.p)
		}
		if e.Stats().Matched != 1 {
			t.Fatalf("Matched = %d", e.Stats().Matched)
		}
	})
}

func TestOrder(t *testing.T) {
	t.Run("queue", func(t *testing.T) {
		e := New()
		if !e.Deliver("k", []byte("one")) || !e.Deliver("k", []byte("two")) {
			t.Fatal("Deliver rejected a key")
		}
		first, err := e.Await(context.Background(), "k", 0)
		if err != nil {
			t.Fatal(err)
		}
		first[0] = 'X'
		second, err := e.Await(context.Background(), "k", 0)
		if err != nil {
			t.Fatal(err)
		}
		if string(first) != "Xne" || string(second) != "two" {
			t.Fatalf("payloads = %q %q", first, second)
		}
	})

	t.Run("waiters", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := New()
			const key = "k"
			out := make([]chan result, 2)
			for i := range out {
				out[i] = make(chan result, 1)
				go func(i int) {
					p, err := e.Await(context.Background(), key, 2*time.Second)
					out[i] <- result{p, err}
				}(i)
				waitForWaiters(t, e, key, i+1)
			}
			if !e.Deliver(key, []byte("first")) || !e.Deliver(key, []byte("second")) {
				t.Fatal("Deliver rejected a key")
			}
			want := []string{"first", "second"}
			for i := range want {
				select {
				case got := <-out[i]:
					if got.err != nil {
						t.Fatal(got.err)
					}
					if string(got.p) != want[i] {
						t.Fatalf("waiter %d got %q, want %s", i, got.p, want[i])
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("waiter %d blocked", i)
				}
			}
		})
	})
}

func TestTimeoutLeavesLaterPayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New()
		start := time.Now()
		_, err := e.Await(context.Background(), "k", 15*time.Millisecond)
		if !errors.Is(err, ErrTimeout) {
			t.Fatalf("err = %v, want ErrTimeout", err)
		}
		if waited := time.Since(start); waited != 15*time.Millisecond {
			t.Fatalf("Await timed out after %s, want 15ms", waited)
		}
		if e.Stats().Expired == 0 {
			t.Fatal("Expired was not incremented")
		}
		if !e.Deliver("k", []byte("later")) {
			t.Fatal("Deliver rejected a key")
		}
		got, err := e.Await(context.Background(), "k", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "later" {
			t.Fatalf("payload = %q, want later", got)
		}
		if e.Stats().Matched != 1 || e.Stats().Expired != 1 {
			t.Fatalf("stats = %+v", e.Stats())
		}
	})
}

func TestNonPositiveTimeout(t *testing.T) {
	cases := []time.Duration{0, -1}
	for _, timeout := range cases {
		e := New()
		_, err := e.Await(context.Background(), "k", timeout)
		if !errors.Is(err, ErrTimeout) {
			t.Fatalf("timeout %s err = %v", timeout, err)
		}
		if e.Stats().Expired != 1 {
			t.Fatalf("timeout %s Expired = %d", timeout, e.Stats().Expired)
		}
	}
}

func TestCancelUnblocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New()
		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() {
			_, err := e.Await(ctx, "k", time.Minute)
			errc <- err
		}()
		waitForWaiters(t, e, "k", 1)
		cancel()
		select {
		case err := <-errc:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Await did not return after cancel")
		}
		if e.Stats().Expired != 0 {
			t.Fatalf("Expired = %d after cancel", e.Stats().Expired)
		}
		if !e.Deliver("k", []byte("after")) {
			t.Fatal("Deliver rejected a key")
		}
		got, err := e.Await(context.Background(), "k", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "after" {
			t.Fatalf("payload = %q, want after", got)
		}
	})
}

func TestCancelledContextWithQueuedPayload(t *testing.T) {
	e := New()
	if !e.Deliver("k", []byte("ready")) {
		t.Fatal("Deliver rejected a key")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := e.Await(ctx, "k", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "ready" {
		t.Fatalf("payload = %q, want ready", got)
	}
}

func TestEmptyKeyRejected(t *testing.T) {
	e := New()
	e.Register("")
	if e.Deliver("", []byte("nope")) {
		t.Fatal("Deliver accepted an empty key")
	}
	e.Register("session")
	if !e.Deliver("session", []byte("yes")) {
		t.Fatal("Deliver rejected a key")
	}
	st := e.Stats()
	if st.Rejected == 0 {
		t.Fatal("Rejected was not incremented")
	}
	if st.Registered != 1 || st.Delivered != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestShard(t *testing.T) {
	bounds := []struct {
		n    int
		want int
	}{
		{n: 0, want: 0},
		{n: 1, want: 0},
		{n: -3, want: 0},
	}
	for _, tc := range bounds {
		if got := Shard("a", tc.n); got != tc.want {
			t.Fatalf("Shard(a, %d) = %d, want %d", tc.n, got, tc.want)
		}
	}

	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	seen := map[int]struct{}{}
	for _, key := range keys {
		first := Shard(key, 8)
		second := Shard(key, 8)
		if first != second || first < 0 || first >= 8 {
			t.Fatalf("Shard(%s, 8) = %d then %d", key, first, second)
		}
		seen[first] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("partitions = %v, want at least two", seen)
	}
}

type result struct {
	p   []byte
	err error
}

// waitForWaiters waits until every other goroutine in the synctest bubble
// is blocked, then checks that n Awaits on key are parked. It must run
// inside synctest.Test.
func waitForWaiters(t *testing.T, e *Engine, key string, n int) {
	t.Helper()
	synctest.Wait()
	sh := e.shard(key)
	sh.mu.Lock()
	got := len(sh.waiters[key])
	sh.mu.Unlock()
	if got != n {
		t.Fatalf("%d waiters parked on %q, want %d", got, key, n)
	}
}

func TestDeliverRefusesPastQueueCap(t *testing.T) {
	synctest.Test(t, testDeliverRefusesPastQueueCap)
}

func testDeliverRefusesPastQueueCap(t *testing.T) {
	e := New()
	e.SetMaxQueuedBytes(3 * (64 + 4))
	for i := range 3 {
		if !e.Deliver(fmt.Sprintf("k%d", i), []byte("abcd")) {
			t.Fatalf("delivery %d refused under the cap", i)
		}
	}
	if e.Deliver("k3", []byte("abcd")) {
		t.Fatal("delivery past the cap was queued")
	}
	if st := e.Stats(); st.Dropped != 1 || st.Delivered != 3 {
		t.Fatalf("stats %+v", st)
	}
	// Taking one frees its room.
	if _, err := e.Await(context.Background(), "k0", time.Second); err != nil {
		t.Fatal(err)
	}
	if !e.Deliver("k3", []byte("abcd")) {
		t.Fatal("room freed by Await was not reused")
	}
	// A waiter takes a payload directly, whatever the queue holds.
	done := make(chan []byte, 1)
	go func() {
		p, _ := e.Await(context.Background(), "w", 5*time.Second)
		done <- p
	}()
	waitForWaiters(t, e, "w", 1)
	if !e.Deliver("w", []byte("direct")) {
		t.Fatal("waiter did not take the payload")
	}
	if p := <-done; string(p) != "direct" {
		t.Fatalf("payload %q", p)
	}
}

// A payload too large for the cap must not, while it is being refused,
// crowd out a small one that fits: adding first and rolling back let the
// total pass the cap for a moment and dropped the small payload too.
func TestDeliverOversizeDoesNotCrowdOutSmall(t *testing.T) {
	e := New()
	e.SetMaxQueuedBytes(1000)
	big := make([]byte, 5000)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				e.Deliver("big", big)
			}
		}
	}()
	for i := range 20000 {
		key := fmt.Sprintf("s%d", i%7)
		if !e.Deliver(key, []byte("x")) {
			close(stop)
			<-done
			t.Fatalf("delivery %d of a 65-byte payload refused under a 1000-byte cap", i)
		}
		if _, err := e.Await(context.Background(), key, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-done
}
