package data

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func TestUniqueEightShards(t *testing.T) {
	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("id,name\n")
	for i := range 80 {
		fmt.Fprintf(&b, "user-%02d,row\n", i)
	}
	if err := os.WriteFile(filepath.Join(dir, "users.csv"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location:      "users.csv",
		Format:        "csv",
		SelectionMode: "unique",
		PartitionRule: "shard",
	}}}
	seen := map[string]int{}
	for shard := range uint32(8) {
		s, err := Load(plan, dir, shard, 8, 99)
		if err != nil {
			t.Fatal(err)
		}
		local := map[string]struct{}{}
		for {
			row, err := s.Next(0)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			id := row["id"]
			if _, ok := local[id]; ok {
				t.Fatalf("shard %d repeated %s", shard, id)
			}
			local[id] = struct{}{}
			seen[id]++
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 80 {
		t.Fatalf("union %d, want 80", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s on %d shards", id, n)
		}
	}
}

func TestReloadAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rows.csv")
	if err := os.WriteFile(path, []byte("id\n1\n2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location:      "rows.csv",
		Format:        "csv",
		SelectionMode: "sequential",
		PartitionRule: "shard",
	}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := mustRow(t, s, "id"); got != "1" {
		t.Fatalf("first %s", got)
	}
	if got := mustRow(t, s, "id"); got != "2" {
		t.Fatalf("second %s", got)
	}
	if _, err := s.Next(0); !errors.Is(err, io.EOF) {
		t.Fatalf("eof: %v", err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("3\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := mustRow(t, s, "id"); got != "3" {
		t.Fatalf("appended row %s", got)
	}
}

func TestShardPartitionAndGenerator(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ids.csv"), []byte("id\na\nb\nc\nd\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{
		{Location: "ids.csv", Format: "csv", SelectionMode: "sequential", PartitionRule: "shard"},
		{Location: "range:1-100", Format: "generator", SelectionMode: "sequential"},
	}}
	s0, err := Load(plan, dir, 0, 2, 7)
	if err != nil {
		t.Fatal(err)
	}
	defer s0.Close()
	var even []string
	for {
		row, err := s0.Next(0)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		even = append(even, row["id"])
	}
	if strings.Join(even, ",") != "a,c" {
		t.Fatalf("shard 0: %v", even)
	}
	s1, err := Load(plan, dir, 1, 2, 7)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	var odd []string
	for {
		row, err := s1.Next(0)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		odd = append(odd, row["id"])
	}
	if strings.Join(odd, ",") != "b,d" {
		t.Fatalf("shard 1: %v", odd)
	}

	genPlan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location: "range:1-100", Format: "generator", SelectionMode: "sequential",
	}}}
	gen, err := Load(genPlan, dir, 0, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer gen.Close()
	first, err := gen.Next(0)
	if err != nil {
		t.Fatal(err)
	}
	if first["n"] != "1" {
		t.Fatalf("generator first %#v", first)
	}
	var count = 1
	var last string
	for {
		row, err := gen.Next(0)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		count++
		last = row["n"]
	}
	if count != 100 || last != "100" {
		t.Fatalf("generator count %d last %s", count, last)
	}
}

func TestJSONLAndRandom(t *testing.T) {
	dir := t.TempDir()
	body := "{\"id\":1,\"name\":\"a\"}\n{\"id\":\"2\",\"name\":\"b\"}\n"
	if err := os.WriteFile(filepath.Join(dir, "rows.jsonl"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location: "rows.jsonl", Format: "jsonl", SelectionMode: "random",
	}}}
	a, err := Load(plan, dir, 0, 1, 42)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Load(plan, dir, 0, 1, 42)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()
	for range 5 {
		ra, err := a.Next(0)
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.Next(0)
		if err != nil {
			t.Fatal(err)
		}
		if ra["id"] != rb["id"] || (ra["id"] != "1" && ra["id"] != "2") {
			t.Fatalf("random %v vs %v", ra, rb)
		}
	}
}

func TestSecrets(t *testing.T) {
	p, n, err := ParseSecretURI("secret://env/API_TOKEN")
	if err != nil || p != "env" || n != "API_TOKEN" {
		t.Fatalf("env uri %s %s %v", p, n, err)
	}
	p, n, err = ParseSecretURI("secret://file/tokens/db")
	if err != nil || p != "file" || n != "tokens/db" {
		t.Fatalf("file uri %s %s %v", p, n, err)
	}
	for _, bad := range []string{
		"", "API_TOKEN", "env:API_TOKEN", "http://env/API_TOKEN",
		"secret://", "secret://env", "secret:///name", "not-a-secret",
		"secret://file/../db",
	} {
		if _, _, err := ParseSecretURI(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}

	t.Setenv("PF_TEST_SECRET", "abc")
	got, err := EnvResolver{}.Resolve(context.Background(), "secret://env/PF_TEST_SECRET")
	if err != nil || got != "abc" {
		t.Fatalf("env resolve %q %v", got, err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "db"), []byte("s3cret\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err = (FileResolver{Dir: dir}).Resolve(context.Background(), "secret://file/db")
	if err != nil || got != "s3cret" {
		t.Fatalf("file resolve %q %v", got, err)
	}
	if _, err := (FileResolver{Dir: dir}).Resolve(context.Background(), "secret://file/../db"); err == nil {
		t.Fatal("file resolver accepted ..")
	}
	if _, err := (FileResolver{Dir: dir}).Resolve(context.Background(), "secret://file/../../etc/passwd"); err == nil {
		t.Fatal("file resolver accepted nested ..")
	}

	var buf bytes.Buffer
	w := ScrubWriter(&buf, []string{"super-secret"})
	if _, err := io.WriteString(w, "prefix super-"); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf.Bytes(), []byte("super-secret")) {
		t.Fatalf("leaked early: %q", buf.Bytes())
	}
	if _, err := io.WriteString(w, "secret suffix"); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf.Bytes(), []byte("super-secret")) {
		t.Fatalf("leaked: %q", buf.Bytes())
	}
	if !bytes.Contains(buf.Bytes(), []byte("prefix ")) || !bytes.Contains(buf.Bytes(), []byte(" suffix")) {
		t.Fatalf("scrubbed too much: %q", buf.Bytes())
	}

	// A tail that could start a secret is held back until Close.
	var tail bytes.Buffer
	cw := ScrubWriter(&tail, []string{"cd"})
	if _, err := io.WriteString(cw, "abc"); err != nil {
		t.Fatal(err)
	}
	if tail.String() != "ab" {
		t.Fatalf("before close %q", tail.String())
	}
	if err := cw.Close(); err != nil || tail.String() != "abc" {
		t.Fatalf("after close %q %v", tail.String(), err)
	}
}

func TestFileResolverRejectsSymlinkEscape(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "outside")
	if err := os.WriteFile(outside, []byte("leaked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "secrets")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "db")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	got, err := (FileResolver{Dir: dir}).Resolve(context.Background(), "secret://file/db")
	if err == nil {
		t.Fatalf("file resolver followed a symlink out of Dir and read %q", got)
	}
	if !strings.Contains(err.Error(), "rejected path") {
		t.Fatalf("err = %v, want a rejected path error", err)
	}

	// A symlink that stays inside Dir still resolves.
	if err := os.WriteFile(filepath.Join(dir, "real"), []byte("inside\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(dir, "alias")); err != nil {
		t.Fatal(err)
	}
	got, err = (FileResolver{Dir: dir}).Resolve(context.Background(), "secret://file/alias")
	if err != nil || got != "inside" {
		t.Fatalf("inside symlink resolve %q %v", got, err)
	}
}

func TestTeardownAll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var ran []string
	l := Lifecycle{
		Setup: []Hook{
			{Name: "setup-a", Fn: func(ctx context.Context) error { return errors.New("nope") }},
			{Name: "setup-b", Fn: func(ctx context.Context) error {
				t.Fatal("setup continued after error")
				return nil
			}},
		},
		Teardown: []Hook{
			{Name: "first", Fn: func(ctx context.Context) error {
				ran = append(ran, "first")
				if ctx.Err() != nil {
					t.Fatal("teardown received a cancelled context")
				}
				return errors.New("boom")
			}},
			{Name: "second", Fn: func(ctx context.Context) error {
				ran = append(ran, "second")
				if ctx.Err() != nil {
					t.Fatal("teardown received a cancelled context")
				}
				return nil
			}},
		},
	}
	if err := l.SetupAll(context.Background()); err == nil {
		t.Fatal("setup should fail")
	}
	if err := l.TeardownAll(ctx); err == nil {
		t.Fatal("expected teardown error")
	}
	if strings.Join(ran, ",") != "first,second" {
		t.Fatalf("ran %v", ran)
	}
}

func mustRow(t *testing.T, s *Set, col string) string {
	t.Helper()
	row, err := s.Next(0)
	if err != nil {
		t.Fatal(err)
	}
	return row[col]
}

// Reload may run while sessions draw rows (run under -race).
func TestReloadDuringNext(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rows.csv"), []byte("id\n1\n2\n3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location: "rows.csv", Format: "csv", SelectionMode: "random", PartitionRule: "shard",
	}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			if _, err := s.Next(0); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 20 {
		if err := s.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	_ = s.Close()
	if err := s.Reload(); err == nil {
		t.Fatal("reload after close")
	}
}

// Reload may run while sessions draw rows in cycle mode, where Next moves
// the cursor. Reload used to copy each whole source, cursor included,
// outside the lock to re-read its file, which -race reports.
func TestReloadDuringNextCycle(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rows.csv"), []byte("id\n1\n2\n3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan := &planv0.Plan{DataSources: []*planv0.DataSource{{
		Location: "rows.csv", Format: "csv", SelectionMode: "cycle", PartitionRule: "shard",
	}}}
	s, err := Load(plan, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 2000 {
			if _, err := s.Next(0); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 50 {
		if err := s.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	// The cursor survives the reloads: rows still come round in order.
	first := mustRow(t, s, "id")
	second := mustRow(t, s, "id")
	if first == second {
		t.Fatalf("cycle repeated row %q", first)
	}
}

func TestFormatsAndModesMatchCompiler(t *testing.T) {
	// compiler/lower.go keeps a copy of these lists.
	if strings.Join(Formats, ",") != "csv,jsonl,generator" || strings.Join(Modes, ",") != "cycle,sequential,unique,random" {
		t.Fatalf("update compiler dataFormats/dataModes: %v %v", Formats, Modes)
	}
}

func TestCycleAndColumnOrder(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "u.csv"), []byte("user,pass\nalice,pw1\nbob,pw2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	set, err := Load(&planv0.Plan{DataSources: []*planv0.DataSource{{Location: "u.csv", Format: "csv"}}}, dir, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(set.Columns(0), ","); got != "user,pass" {
		t.Fatalf("columns %s", got)
	}
	var users []string
	for range 5 {
		row, err := set.Next(0)
		if err != nil {
			t.Fatal(err)
		}
		users = append(users, row["user"])
	}
	if strings.Join(users, ",") != "alice,bob,alice,bob,alice" {
		t.Fatalf("cycle %v", users)
	}
}

// A generator range is not materialised: a billion values load at once, and
// the shards split the range into disjoint parts that cover it.
func TestGeneratorLazyAndSharded(t *testing.T) {
	big := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "range:1-1000000000", Format: "generator", SelectionMode: "unique"}}}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	s, err := Load(big, "", 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("loading a 1e9 range allocated %d bytes", grew)
	}
	if row, err := s.Next(0); err != nil || row["n"] != "1" {
		t.Fatalf("first row %v %v", row, err)
	}

	for _, part := range []string{"shard", "unique"} {
		const shards = 3
		seen := map[string]int{}
		for id := range uint32(shards) {
			p := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "range:10-20", Format: "generator", SelectionMode: "sequential", PartitionRule: part}}}
			s, err := Load(p, "", id, shards, 1)
			if err != nil {
				t.Fatal(err)
			}
			for {
				row, err := s.Next(0)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				seen[row["n"]]++
			}
		}
		if len(seen) != 11 {
			t.Fatalf("%s: shards covered %d of 11 values: %v", part, len(seen), seen)
		}
		for v, c := range seen {
			if c != 1 {
				t.Fatalf("%s: value %s on %d shards", part, v, c)
			}
		}
	}

	shared := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "range:1-3", Format: "generator", SelectionMode: "sequential", PartitionRule: "shared"}}}
	s, err = Load(shared, "", 2, 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		row, err := s.Next(0)
		if err != nil {
			break
		}
		got = append(got, row["n"])
	}
	if strings.Join(got, ",") != "1,2,3" {
		t.Fatalf("shared generator on shard 2: %v", got)
	}

	few := &planv0.Plan{DataSources: []*planv0.DataSource{{Location: "range:1-2", Format: "generator", SelectionMode: "sequential"}}}
	s, err = Load(few, "", 2, 3, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(0); !errors.Is(err, io.EOF) {
		t.Fatalf("shard past a short range: %v", err)
	}
}

// Teardown hooks ignore the caller's cancellation but keep its deadline,
// so the engine's teardown budget bounds a hook that hangs.
func TestTeardownAllKeepsDeadline(t *testing.T) {
	synctest.Test(t, testTeardownAllKeepsDeadline)
}

func testTeardownAllKeepsDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var sawDeadline bool
	l := Lifecycle{Teardown: []Hook{{Name: "hang", Fn: func(ctx context.Context) error {
		_, sawDeadline = ctx.Deadline()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	}}}}
	start := time.Now()
	err := l.TeardownAll(ctx)
	if took := time.Since(start); took != 50*time.Millisecond {
		t.Fatalf("teardown took %s, want 50ms: the hook did not see the deadline", took)
	}
	if !sawDeadline || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline seen %t, err %v", sawDeadline, err)
	}
}
