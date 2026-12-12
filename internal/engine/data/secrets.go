package data

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
)

// Resolver materialises a secret:// URI at prepare time.
type Resolver interface {
	Resolve(ctx context.Context, uri string) (string, error)
}

// EnvResolver reads secret://env/<NAME> from the process environment.
type EnvResolver struct{}

// FileResolver reads secret://file/<name> from files under Dir.
// Paths that escape Dir, including "..", are rejected.
type FileResolver struct {
	Dir string
}

// ParseSecretURI splits secret://provider/name. Other schemes are rejected.
func ParseSecretURI(uri string) (provider, name string, err error) {
	u, err := url.Parse(uri)
	if err != nil {
		return "", "", fmt.Errorf("secret uri: %w", err)
	}
	if u.Scheme != "secret" || u.Opaque != "" || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return "", "", fmt.Errorf("secret uri: want secret://provider/name")
	}
	name = strings.TrimPrefix(u.Path, "/")
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "..") || strings.Contains(name, `\`) {
		return "", "", fmt.Errorf("secret uri: invalid name")
	}
	return u.Host, name, nil
}

// Resolve looks up the environment variable named by the URI.
func (EnvResolver) Resolve(ctx context.Context, uri string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	provider, name, err := ParseSecretURI(uri)
	if err != nil {
		return "", err
	}
	if provider != "env" {
		return "", fmt.Errorf("env resolver: provider %q", provider)
	}
	if !validEnvName(name) {
		return "", fmt.Errorf("env resolver: invalid name %q", name)
	}
	if reservedEnvName(name) {
		return "", fmt.Errorf("env resolver: %s is reserved for PulseForge itself and cannot be read by a plan", name)
	}
	v, ok := os.LookupEnv(name)
	if !ok {
		return "", fmt.Errorf("env resolver: %s is unset", name)
	}
	return v, nil
}

// reservedEnvPrefix covers PulseForge's own credentials (join and controller
// tokens, adapter keys). A plan, which may come from an untrusted author,
// must not be able to read them via secret://env and send them to a target.
// The match is case-insensitive because Windows environment names are.
const reservedEnvPrefix = "PULSEFORGE_"

func reservedEnvName(name string) bool {
	return len(name) >= len(reservedEnvPrefix) && strings.EqualFold(name[:len(reservedEnvPrefix)], reservedEnvPrefix)
}

func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if r == '=' || r == 0 || r == '/' || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

// Resolve reads a file under Dir. ".." and absolute names are rejected.
func (f FileResolver) Resolve(ctx context.Context, uri string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	provider, name, err := ParseSecretURI(uri)
	if err != nil {
		return "", err
	}
	if provider != "file" {
		return "", fmt.Errorf("file resolver: provider %q", provider)
	}
	if f.Dir == "" {
		return "", fmt.Errorf("file resolver: empty dir")
	}
	if strings.Contains(name, "..") || strings.Contains(name, `\`) || strings.HasPrefix(name, "/") || filepath.IsAbs(name) {
		return "", fmt.Errorf("file resolver: rejected path")
	}
	clean := filepath.Clean(name)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) || filepath.IsAbs(clean) {
		return "", fmt.Errorf("file resolver: rejected path")
	}
	root := filepath.Clean(f.Dir)
	full := filepath.Join(root, clean)
	rel, err := filepath.Rel(root, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("file resolver: rejected path")
	}
	// os.OpenInRoot also refuses a symlink under Dir that points outside it.
	fh, err := os.OpenInRoot(root, clean)
	if err != nil {
		if symlinkEscapes(root, full) {
			return "", fmt.Errorf("file resolver: rejected path")
		}
		if pe, ok := errors.AsType[*fs.PathError](err); ok {
			pe.Op, pe.Path = "open", full
		}
		return "", err
	}
	defer fh.Close()
	b, err := io.ReadAll(fh)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

// symlinkEscapes reports whether path, once symlinks are resolved, lies
// outside root. It only picks the error message: os.OpenInRoot enforces
// containment.
func symlinkEscapes(root, path string) bool {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(realRoot, real)
	return err != nil || !filepath.IsLocal(rel)
}

const redacted = "[REDACTED]"

// ScrubWriter copies writes to w with each secret literal replaced.
// A secret split across Write calls is still removed. It holds back a tail
// that could be the start of a secret until more bytes arrive; Close writes
// that tail out (it is not a whole secret), so call Close when done.
func ScrubWriter(w io.Writer, secrets []string) io.WriteCloser {
	seen := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if s != "" {
			seen = append(seen, s)
		}
	}
	slices.SortFunc(seen, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	needles := make([][]byte, len(seen))
	for i, s := range seen {
		needles[i] = []byte(s)
	}
	return &scrubWriter{w: w, secrets: needles}
}

type scrubWriter struct {
	w       io.Writer
	secrets [][]byte
	buf     []byte
}

func (s *scrubWriter) Write(p []byte) (int, error) {
	if len(s.secrets) == 0 {
		return s.w.Write(p)
	}
	s.buf = append(s.buf, p...)
	s.buf = scrubBytes(s.buf, s.secrets)
	keep := holdBack(s.buf, s.secrets)
	emit := len(s.buf) - keep
	if emit > 0 {
		if _, err := s.w.Write(s.buf[:emit]); err != nil {
			return 0, err
		}
		s.buf = append([]byte(nil), s.buf[emit:]...)
	}
	return len(p), nil
}

// Close writes the held-back tail. It does not close the underlying writer.
func (s *scrubWriter) Close() error {
	if len(s.buf) == 0 {
		return nil
	}
	tail := s.buf
	s.buf = nil
	_, err := s.w.Write(tail)
	return err
}

func scrubBytes(buf []byte, secrets [][]byte) []byte {
	for _, sec := range secrets {
		buf = bytes.ReplaceAll(buf, sec, []byte(redacted))
	}
	return buf
}

func holdBack(buf []byte, secrets [][]byte) int {
	max := 0
	for _, sec := range secrets {
		n := min(len(sec)-1, len(buf))
		for k := n; k > max; k-- {
			if bytes.Equal(buf[len(buf)-k:], sec[:k]) {
				max = k
				break
			}
		}
	}
	return max
}
