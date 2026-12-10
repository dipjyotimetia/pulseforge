package plan_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type manifestEntry struct {
	File   string `json:"file"`
	Digest string `json:"digest"`
}

func TestPlanDigests(t *testing.T) {
	fixDir := filepath.Join("fixtures")
	manifestPath := filepath.Join(fixDir, "manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v (run: go run ./conformance/plan/generate_fixtures.go)", err)
	}
	var entries []manifestEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) < 30 {
		t.Fatalf("expected >= 30 fixtures, got %d", len(entries))
	}
	unmarshalOpts := protojson.UnmarshalOptions{DiscardUnknown: false}

	for _, e := range entries {
		t.Run(e.File, func(t *testing.T) {
			path := filepath.Join(fixDir, e.File)
			body, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var plan planv0.Plan
			if strings.HasSuffix(e.File, ".bin") || looksLikeBinary(body) {
				if err := proto.Unmarshal(body, &plan); err != nil {
					t.Fatalf("proto unmarshal: %v", err)
				}
			} else {
				if err := unmarshalOpts.Unmarshal(body, &plan); err != nil {
					t.Fatalf("json unmarshal: %v", err)
				}
			}
			got, err := canonical.DigestHex(&plan)
			if err != nil {
				t.Fatal(err)
			}
			if got != e.Digest {
				t.Fatalf("digest mismatch:\n  got  %s\n  want %s", got, e.Digest)
			}
		})
	}
}

func looksLikeBinary(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	return b[0] != '{' && b[0] != '['
}
