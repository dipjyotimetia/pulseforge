package data

import (
	"bytes"
	"encoding/csv"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// slotRows loads one sequential source and returns every row the way the
// runner binds it to slots: the source's Columns in order, each looked up
// in the row (run.rowSlots).
func slotRows(t *testing.T, format, body string) ([][]string, error) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "d"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "d", Format: format, SelectionMode: "sequential"}}}
	set, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		return nil, err
	}
	cols := set.Columns(0)
	var out [][]string
	for {
		row, err := set.Next(0)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			t.Fatal(err)
		}
		vals := make([]string, 0, len(cols))
		for _, c := range cols {
			vals = append(vals, row[c])
		}
		out = append(out, vals)
	}
}

// FuzzCSVSlots: the slots a CSV row fills are its fields in file order.
func FuzzCSVSlots(f *testing.F) {
	f.Add("id,name\n1,a\n2,b\n")
	f.Add("a,b,c\n1\n\"x,y\",\"q\"\"\",3\n")
	f.Add("\ufeffid,v\r\n1,2\r\n")
	f.Fuzz(func(t *testing.T, body string) {
		rows, err := slotRows(t, "csv", body)
		if err != nil {
			return
		}
		r := csv.NewReader(bytes.NewReader([]byte(body)))
		r.FieldsPerRecord = -1
		recs, err := r.ReadAll()
		if err != nil {
			t.Fatalf("source loaded but csv does not parse: %v", err)
		}
		dup := map[string]bool{}
		for _, h := range recs[0] {
			if dup[h] {
				t.Fatalf("header repeats %q but the source loaded\n%q", h, body)
			}
			dup[h] = true
		}
		if len(rows) != len(recs)-1 {
			t.Fatalf("rows %d, records %d", len(rows), len(recs)-1)
		}
		for i, rec := range recs[1:] {
			for j := range recs[0] {
				want := ""
				if j < len(rec) {
					want = rec[j]
				}
				if rows[i][j] != want {
					t.Fatalf("row %d column %d (%q): slot value %q, file has %q\n%q", i+1, j, recs[0][j], rows[i][j], want, body)
				}
			}
		}
	})
}

// FuzzJSONLSource loads arbitrary JSONL. It must not panic, and every row
// must yield one value per column.
func FuzzJSONLSource(f *testing.F) {
	f.Add("{\"id\":1,\"n\":\"a\"}\n{\"n\":\"b\",\"id\":2}\n")
	f.Add("{\"a\":{\"b\":[1,2]},\"c\":null}\n\n{\"a\":12345678901234567890}\n")
	f.Fuzz(func(t *testing.T, body string) {
		_, _ = slotRows(t, "jsonl", body)
	})
}

// FuzzGeneratorRange: a range:A-B generator yields exactly the values A..B
// across shards, each once.
func FuzzGeneratorRange(f *testing.F) {
	f.Add(int64(1), int64(10), uint8(3))
	f.Add(int64(-5), int64(5), uint8(1))
	f.Add(int64(-9223372036854775808), int64(-9223372036854775800), uint8(4))
	f.Fuzz(func(t *testing.T, a, b int64, shards uint8) {
		if b < a || uint64(b-a) > 2000 || shards == 0 {
			return
		}
		loc := "range:" + itoa(a) + "-" + itoa(b)
		seen := map[string]int{}
		for s := uint32(0); s < uint32(shards); s++ {
			plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: loc, Format: "generator", SelectionMode: "sequential"}}}
			set, err := Load(plan, t.TempDir(), s, uint32(shards), 1)
			if err != nil {
				t.Fatalf("%s: %v", loc, err)
			}
			for {
				row, err := set.Next(0)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				seen[row["n"]]++
			}
		}
		if len(seen) != int(b-a+1) {
			t.Fatalf("%s over %d shards: %d distinct values, want %d", loc, shards, len(seen), b-a+1)
		}
		for v, n := range seen {
			if n != 1 {
				t.Fatalf("%s: value %s seen %d times", loc, v, n)
			}
		}
	})
}

func itoa(v int64) string { return strconv.FormatInt(v, 10) }

// A CSV header that repeats a name is refused at load: rows are keyed by
// name, so "id,name,id" would bind 9 into slot0 instead of 1. Found by
// FuzzCSVSlots (two empty header names).
func TestCSVDuplicateHeaderRefused(t *testing.T) {
	for _, body := range []string{"id,name,id\n1,alice,9\n", ",\n00\n"} {
		rows, err := slotRows(t, "csv", body)
		if err == nil {
			t.Fatalf("%q loaded as %q, want a duplicate-column error", body, rows)
		}
		if !strings.Contains(err.Error(), "appears twice in the header") {
			t.Fatalf("%q: error %v, want a duplicate-column error", body, err)
		}
	}
}
