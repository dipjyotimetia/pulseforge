package compiler

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"slices"
	"strings"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// maxMultipartFile caps one file a multipart field embeds in the plan.
const maxMultipartFile = 1 << 20

// multipartTemplate lowers an http op's multipart: mapping. A string value
// is a text field (with {{name}} substitutions); {file: PATH, filename?,
// contentType?} is a file part whose bytes are read now, relative to the
// scenario file, and embedded base64 in the plan, so its digest covers the
// upload.
func (b *builder) multipartTemplate(n *yNode, slots uint32, field string) []*planv0.TemplateSegment {
	segs := []*planv0.TemplateSegment{literalSegment("{")}
	keys := append([]string(nil), n.keys...)
	slices.Sort(keys)
	for i, k := range keys {
		v := n.vals[k]
		f := field + "." + k
		if i > 0 {
			segs = append(segs, literalSegment(","))
		}
		segs = append(segs, literalSegment(`"`+jsonInner(k)+`":`))
		switch {
		case v != nil && v.kind == yString:
			segs = append(segs, literalSegment(`"`))
			segs = append(segs, b.templateSegments(v.strV, slots, v, f, true)...)
			segs = append(segs, literalSegment(`"`))
		case v != nil && v.kind == yMap:
			if k := firstUnknown(v, "file", "filename", "contentType"); k != "" {
				b.diagf(v.vals[k], "PF009", f+"."+k, "unknown field %q (want file, filename, contentType)", k)
				segs = append(segs, literalSegment("null"))
				continue
			}
			path, ok := v.get("file").str()
			if !ok || path == "" {
				b.diagf(v, "PF009", f+".file", "a multipart file part needs file: a path next to the scenario")
				segs = append(segs, literalSegment("null"))
				continue
			}
			data, ok := b.readPartFile(v.get("file"), path, f+".file")
			if !ok {
				segs = append(segs, literalSegment("null"))
				continue
			}
			name, _ := v.get("filename").str()
			if name == "" {
				name = filepath.Base(path)
			}
			ctype, _ := v.get("contentType").str()
			if ctype == "" {
				ctype = "application/octet-stream"
			}
			segs = append(segs, literalSegment(`{"filename":"`+jsonInner(name)+`","content_type":"`+jsonInner(ctype)+
				`","data":"`+base64.StdEncoding.EncodeToString(data)+`"}`))
		default:
			b.diagf(v, "PF009", f, "a multipart field is a string or {file: PATH}")
			segs = append(segs, literalSegment("null"))
		}
	}
	return append(segs, literalSegment("}"))
}

// readPartFile reads a multipart file part relative to the YAML file that
// names it. Absolute paths and paths that leave that directory are
// refused, like includes, so a plan cannot embed files from elsewhere.
func (b *builder) readPartFile(at *yNode, path, field string) ([]byte, bool) {
	if filepath.IsAbs(path) || strings.HasPrefix(filepath.Clean(path), "..") {
		b.diagf(at, "PF009", field, "file must be a relative path inside the scenario's directory")
		return nil, false
	}
	base := at.file
	if base == "" {
		base = b.rootFile
	}
	full := filepath.Join(filepath.Dir(base), filepath.Clean(path))
	st, err := os.Stat(full)
	if err != nil {
		b.diagf(at, "PF009", field, "cannot read %s: %v", path, err)
		return nil, false
	}
	if st.Size() > maxMultipartFile {
		b.diagf(at, "PF009", field, "%s is %d bytes; multipart files are embedded in the plan and capped at %d", path, st.Size(), maxMultipartFile)
		return nil, false
	}
	data, err := os.ReadFile(full)
	if err != nil {
		b.diagf(at, "PF009", field, "cannot read %s: %v", path, err)
		return nil, false
	}
	return data, true
}
