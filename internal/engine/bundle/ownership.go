package bundle

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/dipjyotimetia/pulseforge/contracts"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

// Owned reports whether dir contains exactly one intact PulseForge bundle.
// Only read paths discovered in the directory, never paths supplied by JSON.
func Owned(dir string) bool {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	var m manifestJSON
	if err != nil || json.Unmarshal(raw, &m) != nil || m.ContractVersion != contracts.Version {
		return false
	}
	expected := make(map[string]bundleFile, len(m.Files))
	for _, f := range m.Files {
		expected[f.Path] = f
	}
	for _, key := range []string{"plan.pb", "counters.pb", "run.json"} {
		if _, ok := expected[key]; !ok {
			return false
		}
	}
	digests := map[string][]byte{}
	err = fs.WalkDir(os.DirFS(dir), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name == "." || name == "histograms" || name == "intervals" {
				return nil
			}
			return fs.ErrInvalid
		}
		if !d.Type().IsRegular() {
			return fs.ErrInvalid
		}
		switch name {
		case "manifest.json":
			return nil
		case "summary.json":
			// The summary is derived after the bundle is sealed.
			var s struct {
				Schema string `json:"schema_version"`
				Run    string `json:"run"`
			}
			b, e := os.ReadFile(filepath.Join(dir, name))
			if e != nil || json.Unmarshal(b, &s) != nil || s.Schema != "summary/v1" || s.Run != m.RunID {
				return fs.ErrInvalid
			}
			return nil
		}
		f, ok := expected[name]
		if !ok {
			return fs.ErrInvalid
		}
		sum, size, e := iev.FileDigest(filepath.Join(dir, filepath.FromSlash(name)))
		if e != nil || size != f.SizeBytes || iev.HexDigest(sum) != f.ContentDigest {
			return fs.ErrInvalid
		}
		digests[name] = sum
		return nil
	})
	return err == nil && len(digests) == len(m.Files) && iev.HexDigest(iev.BundleDigest(digests)) == m.BundleDigest
}
