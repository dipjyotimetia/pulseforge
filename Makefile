.PHONY: proto proto-check proto-python proto-lint test test-race conformance lint staticcheck vuln gate refserver

export PATH := $(PATH):$(shell go env GOPATH)/bin

# Buf drives proto generation, lint, format and breaking checks. The Go
# plugins are pinned as Go tool dependencies in go.mod, so `make proto` needs
# no network beyond the first module download.
BUF_VERSION ?= v1.76.0
BUF ?= go run github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)

proto:
	$(BUF) generate
	$(BUF) generate --template buf.gen.connect.yaml

# proto-check fails when checked-in generated code is stale or missing.
proto-check: proto
	git add -N -- '*.pb.go' '*.connect.go'
	git diff --exit-code -- '*.pb.go' '*.connect.go'

# proto-python regenerates the echo sidecar's stubs from BSR remote plugins.
proto-python:
	$(BUF) generate --template buf.gen.python.yaml

proto-lint:
	$(BUF) lint
	$(BUF) format --diff --exit-code
	$(BUF) breaking --against '.git#branch=main'

test:
	go test ./...

# Check the real scheduler budget before instrumented packages compete for CPU.
test-race:
	go test -count=1 -run '^TestRunSystemLag$$' ./internal/engine/scheduler
	go test -race ./...

conformance:
	go test ./conformance/... ./pkg/adapterkit/...

lint:
	go vet ./...

# staticcheck is pinned as a Go tool dependency in go.mod and built with the
# project's toolchain, so it can read go1.27 code. SA1019 (deprecated APIs)
# is off: the gRPC adapter keeps the v1alpha reflection fallback for older
# servers on purpose, and the conformance host still dials with DialContext.
# prototypes/ holds throwaway spikes and is skipped like in the gofmt check.
staticcheck:
	go tool staticcheck -checks 'inherit,-SA1019' $$(go list ./... | grep -v '/prototypes/')

vuln:
	GOTOOLCHAIN=go1.27.5 go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...

refserver:
	go build -o bin/refserver ./cmd/refserver

pulseforge:
	go build -o bin/pulseforge ./cmd/pulseforge

gate:
	chmod +x prototypes/gate/run_gate.sh
	go run ./prototypes/gate/cmd/gate -smoke
