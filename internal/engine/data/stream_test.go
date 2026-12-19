package data

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// refShardRows is the shard rule as it was specified before rows were
// streamed: dedupe on the first column over the whole file (marking a
// value seen whichever shard it falls on), then deal by hash (unique) or
// by row index. It returns the ids the shard keeps, in file order.
func refShardRows(firsts []string, mode, partition string, shardID, shardCount uint32) []int {
	seen := map[string]bool{}
	unique := mode == "unique" || partition == "unique"
	shared := partition == "none" || partition == "shared"
	var out []int
	for i, first := range firsts {
		if unique {
			if seen[first] {
				continue
			}
			seen[first] = true
		}
		if !shared {
			var on bool
			switch {
			case shardCount <= 1:
				on = shardID == 0
			case unique:
				h := fnv.New32a()
				_, _ = h.Write([]byte(first))
				on = h.Sum32()%shardCount == shardID
			default:
				on = uint32(i)%shardCount == shardID
			}
			if !on {
				continue
			}
		}
		out = append(out, i)
	}
	return out
}

// Streaming a file keeps exactly the rows the whole-file rule keeps, for
// every mode, partition and shard, with repeated first columns.
func TestStreamedShardRowsMatchWholeFileRule(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	dir := t.TempDir()
	var csvb, jsonb strings.Builder
	csvb.WriteString("key,row\n")
	var firsts []string
	for i := range 500 {
		k := fmt.Sprintf("k%d", rng.IntN(120))
		firsts = append(firsts, k)
		fmt.Fprintf(&csvb, "%s,%d\n", k, i)
		fmt.Fprintf(&jsonb, "{\"key\":%q,\"row\":\"%d\"}\n", k, i)
	}
	for name, body := range map[string]string{"d.csv": csvb.String(), "d.jsonl": jsonb.String()} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, format := range []string{"csv", "jsonl"} {
		for _, mode := range []string{"sequential", "unique"} {
			for _, partition := range []string{"", "shard", "unique", "shared"} {
				if mode == "unique" && partition == "shared" {
					continue
				}
				for _, shards := range []uint32{1, 3} {
					for shard := range shards {
						plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "d." + format, Format: format, SelectionMode: mode, PartitionRule: partition}}}
						s, err := Load(plan, dir, shard, shards, 1)
						if err != nil {
							t.Fatal(err)
						}
						var got []string
						for {
							vals, err := s.AppendNext(nil, 0)
							if err != nil {
								break
							}
							got = append(got, vals[1])
						}
						var want []string
						for _, i := range refShardRows(firsts, mode, partition, shard, shards) {
							want = append(want, fmt.Sprint(i))
						}
						if !slices.Equal(got, want) {
							t.Fatalf("%s %s/%s shard %d of %d: got %d rows, want %d", format, mode, partition, shard, shards, len(got), len(want))
						}
					}
				}
			}
		}
	}
}

// AppendNext gives the row's values in Columns order, a JSONL line's
// missing keys as "", and Next the same values by name.
func TestAppendNextFollowsColumns(t *testing.T) {
	dir := t.TempDir()
	body := `{"b":"1","a":"x"}` + "\n" + `{"a":"y"}` + "\n" + `{"c":"z","b":"3"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "d.jsonl"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "d.jsonl", Format: "jsonl", SelectionMode: "sequential"}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if cols := s.Columns(0); !slices.Equal(cols, []string{"b", "a", "c"}) {
		t.Fatalf("columns %v", cols)
	}
	want := [][]string{{"1", "x", ""}, {"", "y", ""}, {"3", "", "z"}}
	for _, w := range want {
		got, err := s.AppendNext([]string{"pre"}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, append([]string{"pre"}, w...)) {
			t.Fatalf("got %v, want pre + %v", got, w)
		}
	}
	s2, _ := Load(plan, dir, 0, 1, 1)
	m, err := s2.Next(0)
	if err != nil || m["b"] != "1" || m["a"] != "x" || m["c"] != "" || len(m) != 3 {
		t.Fatalf("Next = %v, %v", m, err)
	}
}

// After a reload whose file reorders or drops columns, values still land
// in the slots of the columns as they were at Load.
func TestReloadKeepsColumnSlots(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "d.csv")
	if err := os.WriteFile(path, []byte("id,name\n1,ann\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "d.csv", Format: "csv", SelectionMode: "sequential"}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("name,extra\nann,q\nbob,r\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	for _, want := range [][]string{{"", "ann"}, {"", "bob"}} {
		got, err := s.AppendNext(nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}
