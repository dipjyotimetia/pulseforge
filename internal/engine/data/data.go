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
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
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
	rows      []map[string]string
	columns   []string // column names in file order
	total     int      // rows in the file, before shard filtering
	cursor    int64
	rng       *rand.Rand
	// gen, for a generator, computes rows on demand instead of holding
	// them: a 100M-value range costs nothing until it is read.
	gen *genRange
}

// genRange is this shard's slice of a generator range: values
// first, first+stride, first+2*stride ... count of them.
type genRange struct {
	first, stride, count int64
}

func (g *genRange) row(k int64) map[string]string {
	return map[string]string{"n": strconv.FormatInt(g.first+k*g.stride, 10)}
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

func (src *source) row(k int64) map[string]string {
	if src.gen != nil {
		return src.gen.row(k)
	}
	return cloneMap(src.rows[k])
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
	all, firsts, cols, err := src.file().parseAll()
	if err != nil {
		return source{}, err
	}
	src.total = len(all)
	rows := filterRows(all, firsts, src.mode, src.partition, shardID, shardCount)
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

// Next returns the next row for sourceIndex. Cycle wraps to the first row
// after the last. Sequential and unique selections stop with io.EOF.
// Random selection is deterministic for the Load seed.
func (s *Set) Next(sourceIndex int) (map[string]string, error) {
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
		return src.row(src.rng.Int64N(n)), nil
	}
	row := src.row(src.cursor)
	src.cursor++
	return row, nil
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
	for i := range s.sources {
		if s.sources[i].gen == nil {
			s.locks[i].Lock()
			files[i] = s.sources[i].file()
			s.locks[i].Unlock()
		}
	}
	next := make([][]map[string]string, len(files))
	for i, f := range files {
		if f.format == "" {
			continue // a range does not change
		}
		rows, _, err := f.read(s.shardID, s.shardCount)
		if err != nil {
			return err
		}
		next[i] = rows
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

func (f sourceFile) read(shardID, shardCount uint32) ([]map[string]string, []string, error) {
	rows, firsts, cols, err := f.parseAll()
	if err != nil {
		return nil, nil, err
	}
	return filterRows(rows, firsts, f.mode, f.partition, shardID, shardCount), cols, nil
}

func (f sourceFile) parseAll() ([]map[string]string, []string, []string, error) {
	switch f.format {
	case "csv":
		b, err := os.ReadFile(f.path)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("data: %w", err)
		}
		rows, firsts, err := parseCSV(b)
		if err != nil {
			return nil, nil, nil, err
		}
		return rows, firsts, csvHeader(b), nil
	case "jsonl":
		b, err := os.ReadFile(f.path)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("data: %w", err)
		}
		rows, firsts, err := parseJSONL(b)
		if err != nil {
			return nil, nil, nil, err
		}
		return rows, firsts, jsonlKeys(b), nil
	default:
		return nil, nil, nil, fmt.Errorf("data: unknown format %q", f.format)
	}
}

// csvHeader is the CSV header row in file order.
func csvHeader(data []byte) []string {
	r := csv.NewReader(bytes.NewReader(data))
	h, err := r.Read()
	if err != nil {
		return nil
	}
	return h
}

// jsonlKeys lists the object keys of every line in first-seen order.
func jsonlKeys(data []byte) []string {
	seen := map[string]bool{}
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(data))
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

func filterRows(rows []map[string]string, firsts []string, mode, partition string, shardID, shardCount uint32) []map[string]string {
	seen := map[string]struct{}{}
	out := make([]map[string]string, 0, len(rows))
	unique := mode == "unique" || partition == "unique"
	for i := range rows {
		first := ""
		if i < len(firsts) {
			first = firsts[i]
		}
		if unique {
			if _, ok := seen[first]; ok {
				continue
			}
			seen[first] = struct{}{}
		}
		if !sharedPartition(partition) && !onShard(unique, shardID, shardCount, i, first) {
			continue
		}
		out = append(out, rows[i])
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

func cloneMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func parseCSV(data []byte) ([]map[string]string, []string, error) {
	r := csv.NewReader(bytes.NewReader(data))
	// Short rows are padded with "" below, so the reader must not reject
	// them; a row with more fields than the header is still an error.
	r.FieldsPerRecord = -1
	recs, err := r.ReadAll()
	if err != nil {
		return nil, nil, fmt.Errorf("data: csv: %w", err)
	}
	if len(recs) == 0 {
		return nil, nil, fmt.Errorf("data: csv: missing header")
	}
	header := recs[0]
	// Rows are keyed by column name, so a repeated name would bind the
	// later column's value into every slot with that name.
	seen := make(map[string]bool, len(header))
	for _, col := range header {
		if seen[col] {
			return nil, nil, fmt.Errorf("data: csv: column %q appears twice in the header", col)
		}
		seen[col] = true
	}
	for i, rec := range recs[1:] {
		if len(rec) > len(header) {
			return nil, nil, fmt.Errorf("data: csv: data row %d has %d fields, header has %d", i+1, len(rec), len(header))
		}
	}
	rows := make([]map[string]string, 0, len(recs)-1)
	firsts := make([]string, 0, len(recs)-1)
	for _, rec := range recs[1:] {
		m := make(map[string]string, len(header))
		for i, col := range header {
			if i < len(rec) {
				m[col] = rec[i]
			} else {
				m[col] = ""
			}
		}
		first := ""
		if len(rec) > 0 {
			first = rec[0]
		}
		rows = append(rows, m)
		firsts = append(firsts, first)
	}
	return rows, firsts, nil
}

func parseJSONL(data []byte) ([]map[string]string, []string, error) {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var rows []map[string]string
	var firsts []string
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		m, err := parseJSONObject(line)
		if err != nil {
			return nil, nil, fmt.Errorf("data: jsonl line %d: %w", lineNo, err)
		}
		rows = append(rows, m)
	}
	if err := sc.Err(); err != nil {
		return nil, nil, fmt.Errorf("data: jsonl: %w", err)
	}
	// The unique/hash key is the value of the first column (the first key
	// in file order, as Columns reports it), whatever order each line lists
	// its keys in, and empty or missing values included.
	if keys := jsonlKeys(data); len(keys) > 0 {
		firsts = make([]string, len(rows))
		for i, m := range rows {
			firsts[i] = m[keys[0]]
		}
	}
	return rows, firsts, nil
}

func parseJSONObject(line string) (map[string]string, error) {
	dec := json.NewDecoder(strings.NewReader(line))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, fmt.Errorf("expected object")
	}
	out := map[string]string{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := kt.(string)
		if !ok {
			return nil, fmt.Errorf("bad key")
		}
		var raw any
		if err := dec.Decode(&raw); err != nil {
			return nil, err
		}
		val := scalarString(raw)
		out[key] = val
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return out, nil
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
// file sources has a nil digest.
func Digest(plan *planv0.Plan, baseDir string) ([]byte, error) {
	h := sha256.New()
	found := false
	for i, ds := range plan.GetDataSources() {
		switch strings.TrimSpace(ds.GetFormat()) {
		case "csv", "jsonl":
		default:
			continue
		}
		path := ds.GetLocation()
		if !filepath.IsAbs(path) {
			path = filepath.Join(baseDir, path)
		}
		f, err := os.Open(path)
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

// ColumnNames returns the column names a data source fills slots with, in
// slot order, without loading its rows: "n" for a generator, the CSV
// header, or the JSONL keys in first-seen order. The compiler uses it to
// let scenarios refer to data columns by name. A file that cannot be read
// yields nil.
func ColumnNames(ds *planv0.DataSource, baseDir string) []string {
	switch strings.TrimSpace(ds.GetFormat()) {
	case "generator":
		return []string{"n"}
	case "csv", "jsonl":
	default:
		return nil
	}
	path := ds.GetLocation()
	if !filepath.IsAbs(path) {
		path = filepath.Join(baseDir, path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	if ds.GetFormat() == "csv" {
		return csvHeader(raw)
	}
	return jsonlKeys(raw)
}
