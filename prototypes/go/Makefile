.PHONY: build bench clean

ROOT := $(abspath ../..)
BIN := $(abspath ../bin)

build:
	cd $(ROOT) && go build -o $(BIN)/pfproto-go ./prototypes/go/cmd/pfproto

bench:
	cd $(ROOT) && go test ./prototypes/go/... -count=1 -timeout 120s

clean:
	rm -f $(BIN)/pfproto-go