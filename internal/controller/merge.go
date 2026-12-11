package controller

import "fmt"

// FileDigest is one relative path and its content digest.
type FileDigest struct {
	Path   string
	Digest string
}

// MergeCounters sums values that share a key. Nil maps contribute nothing.
func MergeCounters(parts ...map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64)
	for _, part := range parts {
		for k, v := range part {
			out[k] += v
		}
	}
	return out
}

// MergeFiles collapses identical path digests into one entry.
// The same path with two different digests returns an error that includes the path.
func MergeFiles(parts ...[]FileDigest) ([]FileDigest, error) {
	seen := make(map[string]string)
	order := make([]string, 0)
	for _, part := range parts {
		for _, f := range part {
			prev, ok := seen[f.Path]
			if !ok {
				seen[f.Path] = f.Digest
				order = append(order, f.Path)
				continue
			}
			if prev != f.Digest {
				return nil, fmt.Errorf("controller: digest conflict for %s", f.Path)
			}
		}
	}
	out := make([]FileDigest, len(order))
	for i, path := range order {
		out[i] = FileDigest{Path: path, Digest: seen[path]}
	}
	return out, nil
}
