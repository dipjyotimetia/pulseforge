.PHONY: proto test conformance lint gate refserver

export PATH := $(PATH):$(shell go env GOPATH)/bin

PROTO_FILES := \
        contracts/plan/v0/plan.proto \
        contracts/adapter/v0/adapter.proto \
        contracts/evidence/v0/evidence.proto \
        contracts/worker/v0/worker.proto

proto:
        protoc -I . \
                --go_out=. --go_opt=module=github.com/dipjyotimetia/pulseforge \
                --go-grpc_out=. --go-grpc_opt=module=github.com/dipjyotimetia/pulseforge \
                $(PROTO_FILES)

test:
        go test ./...

conformance: proto
        go test ./conformance/...

lint:
        go vet ./...

refserver:
        go build -o bin/refserver ./refserver

gate:
        $(MAKE) -C prototypes/go bench || true
        $(MAKE) -C prototypes/rust bench || true
