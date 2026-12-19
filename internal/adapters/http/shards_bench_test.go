package httpadapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
)

// BenchmarkParallelRequests is many journeys sending at once through one
// adapter: shards=1 is the old single shared transport, whose idle-pool
// lock every request takes twice.
func BenchmarkParallelRequests(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	payload := []byte(`{"url":"` + srv.URL + `/"}`)
	for _, shards := range []int{1, runtime.GOMAXPROCS(0)} {
		b.Run("shards="+strconv.Itoa(shards), func(b *testing.B) {
			a := New()
			if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1", "transport_shards": strconv.Itoa(shards), "captures": "on_rules", "max_idle_per_host": "1024"}); err != nil {
				b.Fatal(err)
			}
			var seq atomic.Int64
			b.ReportAllocs()
			b.SetParallelism(16)
			b.RunParallel(func(pb *testing.PB) {
				key := "s-" + strconv.FormatInt(seq.Add(1), 10)
				for pb.Next() {
					out, err := a.Execute(context.Background(), key, &adapterv0.Operation{OpId: 1, Kind: "get", Payload: payload})
					if err != nil || out.GetStatus() != adapterv0.Status_OK {
						b.Fatalf("out %v err %v", out, err)
					}
				}
			})
		})
	}
}
