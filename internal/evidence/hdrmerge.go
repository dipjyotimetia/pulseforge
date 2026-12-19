package evidence

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
)

// HDR V2 cookies (HdrHistogram's wire format): the outer compressed cookie
// and the inner, uncompressed one, each with the 0x10 word-size bits set
// as every writer sets them.
const (
	v2CompressedCookie int32 = 0x1c849304 | 0x10
	v2Cookie           int32 = 0x1c849303 | 0x10
	v2HeaderSize             = 40
)

// defaultCountsLen is the counts array length of the default geometry.
var defaultCountsLen = func() int {
	// ByteSize is 6*8 + 5*4 + len(counts)*8.
	return (NewLatencyHistogram().ByteSize() - 68) / 8
}()

// Accumulator merges HDR V2 compressed histograms of the default geometry
// straight from their encoded bytes into one counts array that is reused
// from one merge to the next, and encodes the result. It reads each
// payload's run-length encoded counts once and touches only the buckets
// they populate, so merging costs the populated buckets plus one inflate,
// not a decoded 24,576-slot histogram per input and a dense merge over it.
//
// The result is byte for byte what decoding every input with Decompress,
// merging them with Histogram.Merge into the first, and encoding with
// Compress gives, and it accepts and refuses the same inputs.
//
// An Accumulator is not safe for concurrent use; use one per goroutine.
type Accumulator struct {
	counts []int64
	// top is one past the highest index written since the last Reset.
	top   int
	total int64
	ratio float64
	added int
	zr    io.ReadCloser
	zw    *zlib.Writer
	raw   []byte
	pay   []byte
	out   bytes.Buffer
}

// NewAccumulator returns an empty accumulator.
func NewAccumulator() *Accumulator {
	return &Accumulator{counts: make([]int64, defaultCountsLen)}
}

// Reset empties the accumulator for the next series.
func (a *Accumulator) Reset() {
	clear(a.counts[:a.top])
	a.top, a.total, a.ratio, a.added = 0, 0, 0, 0
}

// Count is the merged total count.
func (a *Accumulator) Count() int64 { return a.total }

// Added is how many histograms were merged since the last Reset.
func (a *Accumulator) Added() int { return a.added }

// Add merges one HDR V2 compressed (base64) histogram. A histogram that is
// not of the default geometry, or is corrupt, is refused and leaves the
// accumulator as it was.
func (a *Accumulator) Add(encoded []byte) error {
	n := base64.StdEncoding.DecodedLen(len(encoded))
	if cap(a.raw) < n {
		a.raw = make([]byte, n)
	}
	raw := a.raw[:n]
	n, err := base64.StdEncoding.Decode(raw, encoded)
	if err != nil {
		return err
	}
	raw = raw[:n]
	if len(raw) < 8 {
		return fmt.Errorf("encoded histogram too short: got %d bytes, need at least 8", len(raw))
	}
	if cookie := int32(binary.BigEndian.Uint32(raw[0:4])) &^ 0xf0; cookie != v2CompressedCookie&^0xf0 {
		return fmt.Errorf("encoding not supported, only V2 is supported")
	}
	clen := int32(binary.BigEndian.Uint32(raw[4:8]))
	if clen < 0 || int64(clen) > int64(len(raw)-8) {
		return fmt.Errorf("evidence: histogram compressed length %d out of range", clen)
	}
	if err := a.inflate(raw[8 : 8+int(clen)]); err != nil {
		return err
	}
	return nil
}

// inflate reads the header and payload of one compressed histogram and
// adds its counts.
func (a *Accumulator) inflate(compressed []byte) error {
	var err error
	if a.zr == nil {
		a.zr, err = zlib.NewReader(bytes.NewReader(compressed))
	} else {
		err = a.zr.(zlib.Resetter).Reset(bytes.NewReader(compressed), nil)
	}
	if err != nil {
		return err
	}
	var head [v2HeaderSize]byte
	if n, rerr := io.ReadFull(a.zr, head[:]); rerr != nil {
		if rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
			return rerr
		}
		return fmt.Errorf("decompressed histogram truncated: got %d bytes, need at least %d", n, v2HeaderSize)
	}
	if cookie := int32(binary.BigEndian.Uint32(head[0:4])) &^ 0xf0; cookie != v2Cookie&^0xf0 {
		return fmt.Errorf("encoding not supported, only V2 is supported")
	}
	payLen := int32(binary.BigEndian.Uint32(head[4:8]))
	sig := int64(int32(binary.BigEndian.Uint32(head[12:16])))
	lo := int64(binary.BigEndian.Uint64(head[16:24]))
	hi := int64(binary.BigEndian.Uint64(head[24:32]))
	ratio := math.Float64frombits(binary.BigEndian.Uint64(head[32:40]))
	if !defaultGeometry(lo, hi, sig) {
		return geometryError(lo, hi, sig)
	}
	if payLen < 0 || int64(payLen) > int64(len(a.counts))*9 {
		return fmt.Errorf("evidence: histogram payload length %d out of range", payLen)
	}
	if cap(a.pay) < int(payLen)+1 {
		a.pay = make([]byte, int(payLen)+1)
	}
	pay := a.pay[:int(payLen)+1]
	// One byte past the payload detects trailing data; reaching EOF also
	// verifies the zlib checksum.
	got, rerr := io.ReadFull(a.zr, pay)
	if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
		return rerr
	}
	if got != int(payLen) {
		return fmt.Errorf("PayloadLength should have the same size of the actual payload. got %d want %d", got, payLen)
	}
	// Check that the stream really ends (and its checksum holds).
	var one [1]byte
	if _, rerr := a.zr.Read(one[:]); rerr != io.EOF {
		if rerr == nil {
			return errors.New("evidence: histogram has trailing data")
		}
		return rerr
	}
	return a.addPayload(pay[:payLen], ratio)
}

// addPayload walks a V2 payload (zig-zag LEB128 counts, negative values
// runs of zeros). It validates the whole payload before adding anything,
// as a decode would refuse it whole.
func (a *Accumulator) addPayload(pay []byte, ratio float64) error {
	countsLen := int64(len(a.counts))
	var idx, sum int64
	for pos := 0; pos < len(pay); {
		v, n, err := zigZagDecode(pay[pos:])
		if err != nil {
			return err
		}
		pos += n
		if v < 0 {
			z := -v
			if z <= 0 || z > countsLen-idx {
				return fmt.Errorf("corrupt histogram payload: zero-run of %d at index %d overflows counts array of length %d", z, idx, countsLen)
			}
			idx += z
			continue
		}
		if idx >= countsLen {
			return fmt.Errorf("corrupt histogram payload: index %d overflows counts array of length %d", idx, countsLen)
		}
		if v > math.MaxInt64-sum {
			return fmt.Errorf("corrupt histogram payload: bucket counts sum past MaxInt64 at index %d", idx)
		}
		sum += v
		idx++
	}
	// Valid: add it. Histogram.Merge drops a bucket whose count would push
	// the total past MaxInt64; so does this.
	idx = 0
	for pos := 0; pos < len(pay); {
		v, n, _ := zigZagDecode(pay[pos:])
		pos += n
		if v < 0 {
			idx -= v
			continue
		}
		if v > 0 && v <= math.MaxInt64-a.total {
			a.counts[idx] += v
			a.total += v
			a.top = max(a.top, int(idx)+1)
		}
		idx++
	}
	if a.added == 0 {
		a.ratio = ratio
	}
	a.added++
	return nil
}

// Encode returns the merged histogram as HDR V2 compressed (base64) bytes.
func (a *Accumulator) Encode() ([]byte, error) {
	limit := max(a.top, 1)
	a.pay = a.pay[:0]
	for i := 0; i < limit; {
		c := a.counts[i]
		i++
		if c == 0 {
			zeros := int64(1)
			for i < limit && a.counts[i] == 0 {
				zeros++
				i++
			}
			if zeros > 1 {
				a.pay = zigZagAppend(a.pay, -zeros)
				continue
			}
		}
		a.pay = zigZagAppend(a.pay, c)
	}
	ratio := a.ratio
	if a.added == 0 {
		ratio = 1
	}
	var head [v2HeaderSize]byte
	binary.BigEndian.PutUint32(head[0:], uint32(v2Cookie))
	binary.BigEndian.PutUint32(head[4:], uint32(len(a.pay)))
	binary.BigEndian.PutUint32(head[8:], 0)
	binary.BigEndian.PutUint32(head[12:], uint32(SignificantFigures))
	binary.BigEndian.PutUint64(head[16:], uint64(LowestTrackableNano))
	binary.BigEndian.PutUint64(head[24:], uint64(HighestTrackableNano))
	binary.BigEndian.PutUint64(head[32:], math.Float64bits(ratio))
	a.out.Reset()
	var err error
	if a.zw == nil {
		a.zw, err = zlib.NewWriterLevel(&a.out, zlib.BestCompression)
		if err != nil {
			return nil, err
		}
	} else {
		a.zw.Reset(&a.out)
	}
	if _, err := a.zw.Write(head[:]); err != nil {
		return nil, err
	}
	if _, err := a.zw.Write(a.pay); err != nil {
		return nil, err
	}
	if err := a.zw.Close(); err != nil {
		return nil, err
	}
	z := a.out.Bytes()
	buf := make([]byte, 8+len(z))
	binary.BigEndian.PutUint32(buf[0:], uint32(v2CompressedCookie))
	binary.BigEndian.PutUint32(buf[4:], uint32(len(z)))
	copy(buf[8:], z)
	out := make([]byte, base64.StdEncoding.EncodedLen(len(buf)))
	base64.StdEncoding.Encode(out, buf)
	return out, nil
}

// Proto encodes the merged histogram as evidence.v0.Histogram.
func (a *Accumulator) Proto(seriesKey string) (*evidencev0.Histogram, error) {
	b, err := a.Encode()
	if err != nil {
		return nil, err
	}
	return &evidencev0.Histogram{Config: DefaultConfig(), HdrCompressed: b, SeriesKey: seriesKey}, nil
}

// zigZagDecode reads one zig-zag LEB128 value of at most nine bytes, the
// ninth carrying a full eight bits.
func zigZagDecode(buf []byte) (int64, int, error) {
	var v uint64
	for i := 0; i < 9; i++ {
		if i >= len(buf) {
			return 0, 0, fmt.Errorf("truncated compressed histogram decode. Expected minimum length of %d bytes and got %d", i+1, len(buf))
		}
		b := buf[i]
		if i == 8 {
			v |= uint64(b) << 56
			return int64((v >> 1) ^ -(v & 1)), 9, nil
		}
		v |= uint64(b&0x7f) << (7 * i)
		if b&0x80 == 0 {
			return int64((v >> 1) ^ -(v & 1)), i + 1, nil
		}
	}
	panic("unreachable")
}

// zigZagAppend appends v in zig-zag LEB128 of at most nine bytes.
func zigZagAppend(buf []byte, s int64) []byte {
	v := uint64((s << 1) ^ (s >> 63))
	for i := 0; i < 8; i++ {
		if v>>7 == 0 {
			return append(buf, byte(v))
		}
		buf = append(buf, byte(v&0x7f)|0x80)
		v >>= 7
	}
	return append(buf, byte(v))
}
