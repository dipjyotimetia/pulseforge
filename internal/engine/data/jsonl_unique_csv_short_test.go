package data

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func bhLoad(t *testing.T, name, body, format, mode, partition string) []string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: name, Format: format, SelectionMode: mode, PartitionRule: partition}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return drain(t, s)
}

// Unique dedupes JSONL rows on the first column: the first key in file
// order (Columns), whatever order a given line lists its keys in (JSON
// objects are unordered). Distinct ids must not be dropped as duplicates.
func TestJSONLUniqueDedupesOnWrongKey(t *testing.T) {
	body := `{"id":"u1","tenant":"acme"}
{"tenant":"acme","id":"u2"}
{"tenant":"acme","id":"u3"}
`
	got := bhLoad(t, "users.jsonl", body, "jsonl", "unique", "")
	slices.Sort(got)
	if strings.Join(got, ",") != "u1,u2,u3" {
		t.Fatalf("unique rows = %v, want [u1 u2 u3] (distinct ids dropped as duplicates)", got)
	}
}

// An empty first-column value is the dedupe key itself; it must not fall
// through to the next non-empty value of the line.
func TestJSONLUniqueEmptyFirstValue(t *testing.T) {
	body := `{"id":"a","tag":"x"}
{"id":"","tag":"a"}
`
	got := bhLoad(t, "t.jsonl", body, "jsonl", "unique", "")
	if len(got) != 2 {
		t.Fatalf("unique rows = %q, want 2 rows (row with id \"\" deduped against id \"a\" via its tag)", got)
	}
}

// parseCSV fills missing trailing fields of a short row with "" (the
// reader used to reject short rows before the padding could run).
func TestCSVShortRowPadded(t *testing.T) {
	got := bhLoad(t, "u.csv", "id,name,email\nu1,alice,a@x\nu2,bob\n", "csv", "sequential", "")
	if len(got) != 2 {
		t.Fatalf("rows = %v", got)
	}
}

// A row with more fields than the header is still an error: its extra
// values have no column to go to.
func TestCSVLongRowRejected(t *testing.T) {
	if _, _, err := parseCSV([]byte("id,name\nu1,alice\nu2,bob,extra\n")); err == nil || !strings.Contains(err.Error(), "data row 2 has 3 fields, header has 2") {
		t.Fatalf("long row: %v", err)
	}
	rows, firsts, err := parseCSV([]byte("id,name,email\nu2,bob\n"))
	if err != nil || len(rows) != 1 || rows[0]["email"] != "" || rows[0]["name"] != "bob" || firsts[0] != "u2" {
		t.Fatalf("short row: %v %v %v", rows, firsts, err)
	}
}
