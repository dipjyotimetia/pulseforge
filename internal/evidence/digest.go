package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"slices"
)

// FileDigest returns SHA-256 of file bytes.
func FileDigest(path string) ([]byte, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return nil, 0, err
	}
	return h.Sum(nil), n, nil
}

// BundleDigest computes SHA-256 over concatenated member digests in lexicographic path order.
func BundleDigest(memberDigests map[string][]byte) []byte {
	paths := make([]string, 0, len(memberDigests))
	for p := range memberDigests {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	h := sha256.New()
	for _, p := range paths {
		_, _ = h.Write(memberDigests[p])
	}
	return h.Sum(nil)
}

// HexDigest formats digest bytes for JSON.
func HexDigest(d []byte) string {
	return hex.EncodeToString(d)
}

// ParseHexDigest decodes a hex digest string.
func ParseHexDigest(s string) ([]byte, error) {
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, err
	}
	if len(b) != sha256.Size {
		return nil, fmt.Errorf("digest length %d", len(b))
	}
	return b, nil
}
