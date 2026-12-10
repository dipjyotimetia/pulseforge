.PHONY: build bench clean

ROOT := $(abspath ../..)
BIN := $(abspath ../bin)

build:
	cargo build --release --manifest-path Cargo.toml
	mkdir -p $(BIN)
	cp target/release/pfproto-rust $(BIN)/pfproto-rust

bench:
	cargo test --manifest-path Cargo.toml --release -- --nocapture

clean:
	cargo clean
	rm -f $(BIN)/pfproto-rust