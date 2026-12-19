// Package data loads sharded CSV, JSONL, and generator tables, resolves
// secret:// URIs, and runs lifecycle hooks outside the executor hot path.
package data

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// ErrClosed is returned by Next and Reload after Close.
var ErrClosed = errors.New("data: closed")

// Set is the shard-local view of a plan's data sources.
type Set struct {
	shardID    uint32
	shardCount uint32
	sources    []source
	// locks[i] guards sources[i]'s cursor, rng and rows: journeys
	// drawing from different sources do not wait on each other.
	locks    []sync.Mutex
	closed   atomic.Bool
	warnings []string
}

// Partitions lists the partition rules a data source may use:
//
//	shard (or empty)  rows are dealt round-robin across shards, so each
//	                  shard sees a disjoint 1/N of the file
//	unique            rows are deduplicated on their first column and
//	                  split across shards by its hash
//	none, shared      every shard sees every row (a shared lookup table)
var Partitions = []string{"shard", "unique", "none", "shared"}

// sharedPartition reports whether a partition rule gives every shard all rows.
func sharedPartition(rule string) bool {
	return rule == "none" || rule == "shared"
}

// Warnings are load-time findings that do not stop the run, such as a
// partitioned source with fewer rows than shards (some shards get none).
func (s *Set) Warnings() []string {
	if s == nil {
		return nil
	}
	return append([]string(nil), s.warnings...)
}

type source struct {
	format    string
	mode      string
	partition string
	location  string
	path      string
	// rows are this shard's rows of a file source, each its values in
	// columns order (a JSONL row may be shorter: its missing tail is "").
	// Rows share the column names instead of each holding a map.
	rows    [][]string
	columns []string // column names in file order
	total   int      // rows in the file, before shard filtering
	cursor  int64
	rng     *rand.Rand
	// gen, for a generator, computes rows on demand instead of holding
	// them: a 100M-value range costs nothing until it is read.
	gen *genRange
}

// genRange is this shard's slice of a generator range: values
// first, first+stride, first+2*stride ... count of them.
type genRange struct {
	first, stride, count int64
}

func (g *genRange) value(k int64) string {
	return strconv.FormatInt(g.first+k*g.stride, 10)
}

// newGenRange is shard shardID's part of [start, end]. A shared partition
// gives every shard every value; otherwise value i (counting from start)
// belongs to shard i mod shardCount, so the shards' parts are disjoint and
// together cover the range. The values of a range are distinct, so the
// unique partition splits them the same way.
func newGenRange(start, end int64, partition string, shardID, shardCount uint32) *genRange {
	n := end - start + 1
	if sharedPartition(partition) {
		return &genRange{first: start, stride: 1, count: n}
	}
	if shardCount <= 1 {
		if shardID != 0 {
			return &genRange{stride: 1}
		}
		return &genRange{first: start, stride: 1, count: n}
	}
	id, sc := int64(shardID), int64(shardCount)
	if id >= n {
		return &genRange{stride: sc}
	}
	return &genRange{first: start + id, stride: sc, count: (n - id + sc - 1) / sc}
}

// len is the number of rows this shard may read.
func (src *source) len() int64 {
	if src.gen != nil {
		return src.gen.count
	}
	return int64(len(src.rows))
}

// appendRow appends row k's values in columns order to dst.
func (src *source) appendRow(dst []string, k int64) []string {
	if src.gen != nil {
		return append(dst, src.gen.value(k))
	}
	r := src.rows[k]
	for j := range src.columns {
		v := ""
		if j < len(r) {
			v = r[j]
		}
		dst = append(dst, v)
	}
	return dst
}

// Load reads every data source and keeps the rows that belong to this shard.
// shardCount 0 is treated as 1. seed makes random selection deterministic.
func Load(plan *planv0.Plan, baseDir string, shardID, shardCount uint32, seed uint64) (*Set, error) {
	if plan == nil {
		return nil, fmt.Errorf("data: nil plan")
	}
	if shardCount == 0 {
		shardCount = 1
	}
	s := &Set{shardID: shardID, shardCount: shardCount}
	for i, ds := range plan.GetDataSources() {
		if ds == nil {
			return nil, fmt.Errorf("data: nil source %d", i)
		}
		switch strings.TrimSpace(ds.GetFormat()) {
		case "hook", "allow":
			// Compiler metadata stored beside tables. Not a row source.
			continue
		}
		src, err := newSource(ds, baseDir, shardID, shardCount, seed, i)
		if err != nil {
			return nil, err
		}
		if shardCount > 1 && !sharedPartition(src.partition) && src.format != "generator" {
			if total := src.total; total < int(shardCount) {
				s.warnings = append(s.warnings, fmt.Sprintf(
					"data source %d (%s) has %d rows for %d shards, so some shards get no rows; use partition: none to give every shard every row",
					i, src.location, total, shardCount))
			}
		}
		s.sources = append(s.sources, src)
	}
	s.locks = make([]sync.Mutex, len(s.sources))
	return s, nil
}

func newSource(ds *planv0.DataSource, baseDir string, shardID, shardCount uint32, seed uint64, index int) (source, error) {
	mode := strings.TrimSpace(ds.GetSelectionMode())
	switch mode {
	case "", "cycle":
		// The default recycles rows, as JMeter's CSV Data Set does, so a
		// short file never leaves later journeys with empty values.
		mode = "cycle"
	case "sequential", "random", "unique":
	default:
		return source{}, fmt.Errorf("data: unknown selection mode %q", mode)
	}
	format := strings.TrimSpace(ds.GetFormat())
	switch format {
	case "csv", "jsonl", "generator":
	default:
		return source{}, fmt.Errorf("data: unknown format %q", format)
	}
	switch rule := strings.TrimSpace(ds.GetPartitionRule()); rule {
	case "", "shard", "unique":
	case "none", "shared":
		if mode == "unique" {
			return source{}, fmt.Errorf("data: selection unique cannot use partition %q: every shard would send every row", rule)
		}
	default:
		return source{}, fmt.Errorf("data: unknown partition %q (want shard, unique, none or shared)", rule)
	}
	src := source{
		format:    format,
		mode:      mode,
		partition: strings.TrimSpace(ds.GetPartitionRule()),
		location:  ds.GetLocation(),
		rng:       rand.New(rand.NewPCG(seed, uint64(index)+1)),
	}
	if format != "generator" {
		if filepath.IsAbs(ds.GetLocation()) {
			src.path = ds.GetLocation()
		} else {
			src.path = filepath.Join(baseDir, ds.GetLocation())
		}
	}
	if format == "generator" {
		start, end, err := parseRange(src.location)
		if err != nil {
			return source{}, err
		}
		src.gen = newGenRange(start, end, src.partition, shardID, shardCount)
		src.columns = []string{"n"}
		return src, nil
	}
	rows, cols, total, err := src.file().read(shardID, shardCount)
	if err != nil {
		return source{}, err
	}
	src.total = total
	src.rows = rows
	src.columns = cols
	return src, nil
}

// Modes lists the selection modes a data source may use.
var Modes = []string{"cycle", "sequential", "unique", "random"}

// Formats lists the data source formats Load reads.
var Formats = []string{"csv", "jsonl", "generator"}

// Len is the number of row sources.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.sources)
}

// Columns returns a source's column names in file order: the CSV header,
// the JSONL keys as first seen, or "n" for a generator.
func (s *Set) Columns(sourceIndex int) []string {
	if s == nil || sourceIndex < 0 || sourceIndex >= len(s.sources) {
		return nil
	}
	return append([]string(nil), s.sources[sourceIndex].columns...)
}

// Next returns the next row for sourceIndex, keyed by column name (a JSONL
// line without some key has "" for it). Cycle wraps to the first row
// after the last. Sequential and unique selections stop with io.EOF.
// Random selection is deterministic for the Load seed.
func (s *Set) Next(sourceIndex int) (map[string]string, error) {
	vals, err := s.AppendNext(nil, sourceIndex)
	if err != nil {
		return nil, err
	}
	cols := s.sources[sourceIndex].columns
	out := make(map[string]string, len(cols))
	for j, c := range cols {
		out[c] = vals[j]
	}
	return out, nil
}

// AppendNext appends the next row's values for sourceIndex to dst, one per
// column in Columns order, and returns the extended slice. It is Next
// without building a map, for filling a journey's slots.
func (s *Set) AppendNext(dst []string, sourceIndex int) ([]string, error) {
	if s == nil {
		return nil, fmt.Errorf("data: nil set")
	}
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if sourceIndex < 0 || sourceIndex >= len(s.sources) {
		return nil, fmt.Errorf("data: source index %d out of range", sourceIndex)
	}
	mu := &s.locks[sourceIndex]
	mu.Lock()
	defer mu.Unlock()
	src := &s.sources[sourceIndex]
	n := src.len()
	if src.mode == "cycle" && n > 0 && src.cursor >= n {
		src.cursor = 0
	}
	if n == 0 || (src.mode != "random" && src.cursor >= n) {
		return nil, io.EOF
	}
	if src.mode == "random" {
		return src.appendRow(dst, src.rng.Int64N(n)), nil
	}
	dst = src.appendRow(dst, src.cursor)
	src.cursor++
	return dst, nil
}

// Reload re-reads every source. The sequential cursor is kept, so an appended
// row is returned by the next Next call once earlier rows have been consumed.
func (s *Set) Reload() error {
	if s == nil {
		return fmt.Errorf("data: nil set")
	}
	// Take each source's file settings under the lock, read the files
	// without it so Next is not held up by disk I/O, then swap the rows in
	// under it. Copying a whole source outside the lock would read the
	// cursor while Next moves it.
	if s.closed.Load() {
		return ErrClosed
	}
	files := make([]sourceFile, len(s.sources))
	cols := make([][]string, len(s.sources))
	for i := range s.sources {
		if s.sources[i].gen == nil {
			s.locks[i].Lock()
			files[i] = s.sources[i].file()
			cols[i] = s.sources[i].columns
			s.locks[i].Unlock()
		}
	}
	next := make([][][]string, len(files))
	for i, f := range files {
		if f.format == "" {
			continue // a range does not change
		}
		rows, newCols, _, err := f.read(s.shardID, s.shardCount)
		if err != nil {
			return err
		}
		// Slots were laid out from the columns at Load: keep them, and
		// take each value by name from the file as it reads now.
		next[i] = remap(rows, newCols, cols[i])
	}
	if s.closed.Load() {
		return ErrClosed
	}
	for i := range s.sources {
		if s.sources[i].gen == nil {
			s.locks[i].Lock()
			s.sources[i].rows = next[i]
			s.locks[i].Unlock()
		}
	}
	return nil
}

// Close releases the set. Further Next and Reload calls fail.
func (s *Set) Close() error {
	if s == nil {
		return nil
	}
	s.closed.Store(true)
	return nil
}

// sourceFile is where and how a file source's rows are read. It is fixed
// at Load, so Reload can copy it and read the file without the set's lock.
type sourceFile struct {
	format, mode, partition, path string
}

// file is the source's file settings.
func (src *source) file() sourceFile {
	return sourceFile{format: src.format, mode: src.mode, partition: src.partition, path: src.path}
}

// read streams the file and keeps the rows that belong to shardID. It
// returns them with the file's columns and its row count before shard
// filtering. Only kept rows are held: a shard of a large file costs its
// share of the file, not the whole of it.
func (f sourceFile) read(shardID, shardCount uint32) (rows [][]string, cols []string, total int, err error) {
	fh, err := os.Open(f.path)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("data: %w", err)
	}
	defer fh.Close()
	keep := newRowFilter(f.mode, f.partition, shardID, shardCount)
	add := func(vals []string, first string) {
		if keep.keep(total, first) {
			rows = append(rows, vals)
		}
		total++
	}
	switch f.format {
	case "csv":
		cols, err = scanCSV(fh, add)
	case "jsonl":
		cols, err = scanJSONL(fh, add)
	default:
		err = fmt.Errorf("data: unknown format %q", f.format)
	}
	if err != nil {
		return nil, nil, 0, err
	}
	return rows, cols, total, nil
}

// remap lays rows read with columns from out in columns to: each value by
// name, "" where the file no longer has the column.
func remap(rows [][]string, from, to []string) [][]string {
	if slices.Equal(from, to) {
		return rows
	}
	idx := make(map[string]int, len(from))
	for j, c := range from {
		idx[c] = j
	}
	out := make([][]string, len(rows))
	for i, r := range rows {
		vals := make([]string, len(to))
		for j, c := range to {
			if k, ok := idx[c]; ok && k < len(r) {
				vals[j] = r[k]
			}
		}
		out[i] = vals
	}
	return out
}

// csvHeader is the CSV header row in file order.
func csvHeader(r io.Reader) []string {
	h, err := csv.NewReader(bufio.NewReader(r)).Read()
	if err != nil {
		return nil
	}
	return h
}

// jsonlKeys lists the object keys of every line in first-seen order.
func jsonlKeys(r io.Reader) []string {
	seen := map[string]bool{}
	var out []string
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(line))
		if t, err := dec.Token(); err != nil || t != json.Delim('{') {
			continue
		}
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				break
			}
			k, _ := kt.(string)
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
			var skip json.RawMessage
			if dec.Decode(&skip) != nil {
				break
			}
		}
	}
	return out
}

// rowFilter decides, row by row in file order, which rows a shard keeps.
// Rules (see Partitions): a unique mode or partition drops repeats of a
// first-column value and deals rows by its hash; otherwise rows are dealt
// round-robin by index; a shared partition keeps every row.
type rowFilter struct {
	unique, shared      bool
	shardID, shardCount uint32
	seen                map[string]struct{}
}

func newRowFilter(mode, partition string, shardID, shardCount uint32) *rowFilter {
	return &rowFilter{
		unique:     mode == "unique" || partition == "unique",
		shared:     sharedPartition(partition),
		shardID:    shardID,
		shardCount: shardCount,
		seen:       map[string]struct{}{},
	}
}

// keep reports whether the shard keeps row index (counting every data row
// of the file) whose first column is first. A unique rule deals by the
// value's hash, so all repeats of a value fall on the same shard and the
// shard need only remember the values it kept.
func (f *rowFilter) keep(index int, first string) bool {
	if f.unique {
		if _, dup := f.seen[first]; dup {
			return false
		}
	}
	if !f.shared && !onShard(f.unique, f.shardID, f.shardCount, index, first) {
		return false
	}
	if f.unique {
		f.seen[first] = struct{}{}
	}
	return true
}

// filterRows applies the shard's rule to parsed rows.
func filterRows(rows []map[string]string, firsts []string, mode, partition string, shardID, shardCount uint32) []map[string]string {
	keep := newRowFilter(mode, partition, shardID, shardCount)
	out := make([]map[string]string, 0, len(rows))
	for i := range rows {
		first := ""
		if i < len(firsts) {
			first = firsts[i]
		}
		if keep.keep(i, first) {
			out = append(out, rows[i])
		}
	}
	return out
}

func onShard(unique bool, shardID, shardCount uint32, index int, first string) bool {
	if shardCount <= 1 {
		return shardID == 0
	}
	if unique {
		return hashShard(first, shardCount) == shardID
	}
	return uint32(index)%shardCount == shardID
}

func hashShard(val string, n uint32) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(val))
	return h.Sum32() % n
}

// scanCSV reads CSV rows one at a time, calling fn with each data row's
// values in header order (a short row padded with "") and its first field.
// It returns the header.
func scanCSV(r io.Reader, fn func(vals []string, first string)) ([]string, error) {
	cr := csv.NewReader(bufio.NewReaderSize(r, 256*1024))
	// Short rows are padded with "" below, so the reader must not reject
	// them; a row with more fields than the header is still an error.
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true
	rec, err := cr.Read()
	if errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("data: csv: missing header")
	}
	if err != nil {
		return nil, fmt.Errorf("data: csv: %w", err)
	}
	header := slices.Clone(rec)
	// Rows are keyed by column name, so a repeated name would bind the
	// later column's value into every slot with that name.
	seen := make(map[string]bool, len(header))
	for _, col := range header {
		if seen[col] {
			return nil, fmt.Errorf("data: csv: column %q appears twice in the header", col)
		}
		seen[col] = true
	}
	for row := 1; ; row++ {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return header, nil
		}
		if err != nil {
			return nil, fmt.Errorf("data: csv: %w", err)
		}
		if len(rec) > len(header) {
			return nil, fmt.Errorf("data: csv: data row %d has %d fields, header has %d", row, len(rec), len(header))
		}
		// The fields share one string per record, so a kept row costs
		// its line and this slice.
		vals := make([]string, len(header))
		copy(vals, rec)
		first := ""
		if len(rec) > 0 {
			first = rec[0]
		}
		fn(vals, first)
	}
}

// parseCSV parses a whole CSV file into rows keyed by column name, and
// each row's first field.
func parseCSV(data []byte) ([]map[string]string, []string, error) {
	var vals [][]string
	var firsts []string
	header, err := scanCSV(bytes.NewReader(data), func(v []string, first string) {
		vals = append(vals, v)
		firsts = append(firsts, first)
	})
	if err != nil {
		return nil, nil, err
	}
	return keyed(header, vals), firsts, nil
}

// keyed turns rows of values in cols order into maps by column name.
func keyed(cols []string, vals [][]string) []map[string]string {
	rows := make([]map[string]string, 0, len(vals))
	for _, v := range vals {
		m := make(map[string]string, len(cols))
		for j, c := range cols {
			if j < len(v) {
				m[c] = v[j]
			} else {
				m[c] = ""
			}
		}
		rows = append(rows, m)
	}
	return rows
}

// scanJSONL reads JSONL objects one line at a time (blank lines skipped),
// calling fn with each object's values in column order, the columns being
// the keys in first-seen order so far, and with its first column's value.
// It returns the columns.
func scanJSONL(r io.Reader, fn func(vals []string, first string)) ([]string, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var cols []string
	idx := map[string]int{}
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var vals []string
		err := scanJSONObject(line, func(key, val string) {
			j, ok := idx[key]
			if !ok {
				j = len(cols)
				idx[key] = j
				cols = append(cols, key)
			}
			for len(vals) <= j {
				vals = append(vals, "")
			}
			vals[j] = val
		})
		if err != nil {
			return nil, fmt.Errorf("data: jsonl line %d: %w", lineNo, err)
		}
		// The unique/hash key is the first column's value (the first key
		// in file order, as Columns reports it), whatever order this line
		// lists its keys in; empty or missing values included.
		first := ""
		if len(vals) > 0 {
			first = vals[0]
		}
		fn(vals, first)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("data: jsonl: %w", err)
	}
	return cols, nil
}

// parseJSONL parses a whole JSONL file into rows keyed by column name
// (every column of the file, "" where a line lacks it), and each row's
// first-column value.
func parseJSONL(data []byte) ([]map[string]string, []string, error) {
	var vals [][]string
	var firsts []string
	cols, err := scanJSONL(bytes.NewReader(data), func(v []string, first string) {
		vals = append(vals, v)
		firsts = append(firsts, first)
	})
	if err != nil {
		return nil, nil, err
	}
	return keyed(cols, vals), firsts, nil
}

// scanJSONObject parses one JSONL line, an object, calling fn with each
// key and its value as a string (scalars as written, nested values as
// JSON, null as ""), in the line's order.
func scanJSONObject(line string, fn func(key, val string)) error {
	dec := json.NewDecoder(strings.NewReader(line))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return fmt.Errorf("expected object")
	}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := kt.(string)
		if !ok {
			return fmt.Errorf("bad key")
		}
		var raw any
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		fn(key, scalarString(raw))
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	return nil
}

func scalarString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	case bool:
		return strconv.FormatBool(t)
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

var rangePattern = regexp.MustCompile(`^range:(-?\d+)-(-?\d+)$`)

// parseRange reads a generator's range:A-B bounds. The values are made
// on demand, so the size is not limited beyond fitting an int64 count.
func parseRange(location string) (int64, int64, error) {
	m := rangePattern.FindStringSubmatch(strings.TrimSpace(location))
	if m == nil {
		return 0, 0, fmt.Errorf("data: generator location %q", location)
	}
	start, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("data: generator: %w", err)
	}
	end, err := strconv.ParseInt(m[2], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("data: generator: %w", err)
	}
	if end < start {
		return 0, 0, fmt.Errorf("data: generator: empty range %d-%d", start, end)
	}
	if n := end - start; n < 0 || n == math.MaxInt64 {
		return 0, 0, fmt.Errorf("data: generator: range %d-%d has more values than an int64 counts", start, end)
	}
	return start, end, nil
}

// Digest is a SHA-256 over the plan's file-backed data sources, in plan
// order, as they read from baseDir. Workers of one run compare it so a
// fleet never merges results drawn from different inputs. A plan with no
// file sources has a nil digest. Every source must be a regular file.
func Digest(plan *planv0.Plan, baseDir string) ([]byte, error) {
	return digest(plan, func(loc string) (*os.File, error) {
		if !filepath.IsAbs(loc) {
			loc = filepath.Join(baseDir, loc)
		}
		return os.Open(loc)
	})
}

// DigestIn is Digest for a plan whose data must lie inside root: each
// location is read relative to base (a directory inside root, as a
// path relative to it), and os.Root refuses one that is absolute or
// leaves root, through ".." or a symlink.
func DigestIn(plan *planv0.Plan, root *os.Root, base string) ([]byte, error) {
	return digest(plan, func(loc string) (*os.File, error) { return openIn(root, base, loc) })
}

func digest(plan *planv0.Plan, open func(string) (*os.File, error)) ([]byte, error) {
	h := sha256.New()
	found := false
	for i, ds := range plan.GetDataSources() {
		switch strings.TrimSpace(ds.GetFormat()) {
		case "csv", "jsonl":
		default:
			continue
		}
		f, err := openRegular(open, ds.GetLocation())
		if err != nil {
			return nil, fmt.Errorf("data: source %d: %w", i, err)
		}
		fmt.Fprintf(h, "%d:%s\n", i, ds.GetLocation())
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("data: source %d: %w", i, err)
		}
		found = true
	}
	if !found {
		return nil, nil
	}
	return h.Sum(nil), nil
}

// openIn opens loc relative to base inside root. An absolute loc is
// refused rather than read from the host.
func openIn(root *os.Root, base, loc string) (*os.File, error) {
	if filepath.IsAbs(loc) {
		return nil, fmt.Errorf("location %q is absolute; it must be a relative path inside the plan", loc)
	}
	return root.Open(filepath.Join(base, loc))
}

// openRegular opens loc with open and refuses anything but a regular
// file: a device such as /dev/zero or a FIFO would never end.
func openRegular(open func(string) (*os.File, error), loc string) (*os.File, error) {
	f, err := open(loc)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !st.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%s is not a regular file", loc)
	}
	return f, nil
}

// ColumnNames returns the column names a data source fills slots with, in
// slot order, without loading its rows: "n" for a generator, the CSV
// header, or the JSONL keys in first-seen order. The compiler uses it to
// let scenarios refer to data columns by name. A file that cannot be read,
// or is not a regular file, yields nil.
func ColumnNames(ds *planv0.DataSource, baseDir string) []string {
	return columnNames(ds, func(loc string) (*os.File, error) {
		if !filepath.IsAbs(loc) {
			loc = filepath.Join(baseDir, loc)
		}
		return os.Open(loc)
	})
}

// ColumnNamesIn is ColumnNames for a source that must lie inside root,
// its location relative to base (see DigestIn).
func ColumnNamesIn(ds *planv0.DataSource, root *os.Root, base string) []string {
	return columnNames(ds, func(loc string) (*os.File, error) { return openIn(root, base, loc) })
}

func columnNames(ds *planv0.DataSource, open func(string) (*os.File, error)) []string {
	switch strings.TrimSpace(ds.GetFormat()) {
	case "generator":
		return []string{"n"}
	case "csv", "jsonl":
	default:
		return nil
	}
	f, err := openRegular(open, ds.GetLocation())
	if err != nil {
		return nil
	}
	defer f.Close()
	if strings.TrimSpace(ds.GetFormat()) == "csv" {
		// A header is one line. One that does not end within the first
		// MiB is not read (nil, so names are unresolved) rather than read
		// cut short or without bound (a file of no newlines).
		lr := &io.LimitedReader{R: f, N: maxHeaderBytes}
		h := csvHeader(lr)
		if lr.N == 0 {
			return nil
		}
		return h
	}
	return jsonlKeys(f)
}

// maxHeaderBytes bounds the read of a CSV header for column names.
const maxHeaderBytes = 1 << 20
