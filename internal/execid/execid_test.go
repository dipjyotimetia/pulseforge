package execid

import "testing"

func TestNewIsUniqueAndValid(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		id, err := New()
		if err != nil {
			t.Fatal(err)
		}
		if err := Check(id); err != nil {
			t.Fatalf("New made an id Check refuses: %v", err)
		}
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
	}
}

func TestCheck(t *testing.T) {
	for _, ok := range []string{"a", "x1", "ci-1234", "0abc"} {
		if err := Check(ok); err != nil {
			t.Errorf("%q refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "-a", "a-", "A1", "a_b", "a.b", "a/b", "..", "a b",
		"0123456789012345678901234567890123456789x"} {
		if err := Check(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
