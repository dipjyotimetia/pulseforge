package main

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/pkg/sqladapter"
)

// TestSpannerEmulator runs the adapter against the Cloud Spanner emulator:
//
//	docker run -d -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator
//	SPANNER_EMULATOR_HOST=localhost:9010 go test ./...
func TestSpannerEmulator(t *testing.T) {
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		t.Skip("SPANNER_EMULATOR_HOST is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	a := sqladapter.New(sqladapter.Options{Drivers: drivers, Classify: classify})
	dsn := "projects/pf/instances/load/databases/orders" + time.Now().Format("150405") + "?autoConfigEmulator=true"
	resp, err := a.Prepare(ctx, &adapterv0.PrepareRequest{Config: map[string]string{"driver": "spanner"}, Secrets: map[string]string{"dsn": dsn}})
	if err != nil || !resp.GetReady() {
		t.Fatalf("prepare: %v %s", err, resp.GetErrorMessage())
	}
	defer a.Shutdown(context.Background(), nil)
	run := func(kind, payload string) map[string]any {
		t.Helper()
		out, err := a.Execute(ctx, &adapterv0.Operation{OpId: 1, Kind: kind, Payload: []byte(payload)})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("%s %s: %v %v %s", kind, payload, err, out.GetStatus(), out.GetErrorMessage())
		}
		var c map[string]any
		_ = json.Unmarshal(out.GetCapturesJson(), &c)
		return c
	}
	run("exec", `{"sql":"CREATE TABLE Orders (Id INT64 NOT NULL, Sku STRING(64)) PRIMARY KEY (Id)"}`)
	c := run("tx", `{"statements":[
		{"sql":"INSERT INTO Orders (Id, Sku) VALUES (@id, @sku)","args":{"id":{"int":"1"},"sku":"a"}},
		{"sql":"INSERT INTO Orders (Id, Sku) VALUES (@id, @sku)","args":{"id":{"int":"2"},"sku":"b"}}]}`)
	if c["count"] != float64(2) {
		t.Fatalf("tx %v", c)
	}
	c = run("query", `{"sql":"SELECT Id, Sku FROM Orders WHERE Id >= @min ORDER BY Id","args":{"min":{"int":"1"}}}`)
	if c["count"] != float64(2) || c["row"].(map[string]any)["Sku"] != "a" {
		t.Fatalf("query %v", c)
	}
	// A duplicate key is a Spanner error with a class of its own.
	out, _ := a.Execute(ctx, &adapterv0.Operation{OpId: 2, Kind: "exec", Payload: []byte(`{"sql":"INSERT INTO Orders (Id, Sku) VALUES (1, 'x')"}`)})
	if out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != "already_exists" {
		t.Fatalf("duplicate: %v %q %s", out.GetStatus(), out.GetErrorClass(), out.GetErrorMessage())
	}
}
