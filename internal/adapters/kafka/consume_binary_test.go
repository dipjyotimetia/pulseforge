package kafka

import (
	"encoding/base64"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// A record produced with value_b64 (binary) comes back intact from a
// consume: a value that is not UTF-8 is sent base64-encoded with
// value_encoding "base64", since JSON would replace every invalid byte.
func TestConsumeBinaryValue(t *testing.T) {
	c := startServer(t)
	raw := []byte{0x00, 0xff, 0xfe, 0x80, 'x'}
	out := produce(t, c, "produce", map[string]string{
		"topic": "bin", "key": "k", "value_b64": base64.StdEncoding.EncodeToString(raw),
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("produce %s", out.GetStatus())
	}
	ev := subscribeOne(t, c, "bin", "g")
	if ev.ValueEncoding != "base64" {
		t.Fatalf("value_encoding %q, want base64 (value %q)", ev.ValueEncoding, ev.Value)
	}
	got, err := base64.StdEncoding.DecodeString(ev.Value)
	if err != nil || string(got) != string(raw) {
		t.Fatalf("consumed value % x (%v), produced % x", got, err, raw)
	}
}

// A UTF-8 value is sent as is, with no value_encoding.
func TestConsumeTextValueUnchanged(t *testing.T) {
	c := startServer(t)
	out := produce(t, c, "produce", map[string]string{"topic": "txt", "key": "k", "value": "héllo"})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("produce %s", out.GetStatus())
	}
	ev := subscribeOne(t, c, "txt", "g")
	if ev.Value != "héllo" || ev.ValueEncoding != "" {
		t.Fatalf("value %q encoding %q, want héllo and none", ev.Value, ev.ValueEncoding)
	}
}
