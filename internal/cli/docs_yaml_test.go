package cli

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
)

// docBlock is one ```yaml block from a Markdown file.
type docBlock struct {
	file string
	line int
	text string
}

// scenarioBlocks returns the ```yaml blocks of a Markdown file that should
// compile on their own: blocks preceded by a <!-- fragment --> line are
// excerpts, and Kubernetes manifests (apiVersion:) are not scenarios.
func scenarioBlocks(t *testing.T, path string) []docBlock {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var (
		out     []docBlock
		cur     *docBlock
		inFence bool
		skip    bool
		prev    string
	)
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		switch {
		case inFence && trimmed == "```":
			if cur != nil && !strings.HasPrefix(cur.text, "apiVersion:") && !strings.Contains(cur.text, "\napiVersion:") {
				out = append(out, *cur)
			}
			inFence, cur = false, nil
		case inFence:
			if cur != nil {
				cur.text += line + "\n"
			}
		case strings.HasPrefix(trimmed, "```"):
			inFence = true
			skip = prev == "<!-- fragment -->"
			if (trimmed == "```yaml" || trimmed == "```yml") && !skip {
				cur = &docBlock{file: filepath.Base(path), line: n}
			}
		}
		if !inFence && trimmed != "" {
			prev = trimmed
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every scenario shown in the README and the guide compiles, so a reader who
// copies one gets a working file. Mark an excerpt with <!-- fragment --> on
// the line before its fence.
func TestDocScenariosCompile(t *testing.T) {
	root := filepath.Join("..", "..")
	total := 0
	for _, doc := range []string{"README.md", filepath.Join("docs", "guide.md"), filepath.Join("docs", "adapters.md")} {
		for _, b := range scenarioBlocks(t, filepath.Join(root, doc)) {
			total++
			dir := t.TempDir()
			p := filepath.Join(dir, "scenario.yaml")
			if err := os.WriteFile(p, []byte(b.text), 0o644); err != nil {
				t.Fatal(err)
			}
			_, diags, err := compiler.Compile([]string{p}, compiler.Options{})
			if err != nil {
				msgs := make([]string, 0, len(diags))
				for _, d := range diags {
					msgs = append(msgs, d.Message)
				}
				t.Errorf("%s:%d: yaml block does not compile (mark it <!-- fragment --> if it is an excerpt): %v %s", b.file, b.line, err, strings.Join(msgs, "; "))
			}
		}
	}
	if total == 0 {
		t.Fatal("no yaml blocks found in the docs")
	}
}
