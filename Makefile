CARGO_TARGET_DIR ?= target
export CARGO_TARGET_DIR

.PHONY: build test fmt clippy build-tools test-go clean

build:
	cargo build --locked --release
	mkdir -p bin
	cp "$(CARGO_TARGET_DIR)/release/etcd-plus" bin/

test:
	cargo test --locked

fmt:
	cargo fmt
	go fmt ./...

clippy:
	cargo clippy --all-targets -- -D warnings

build-tools:
	mkdir -p bin
	go build -o bin/ ./cmd/...

test-go:
	go test -race ./...
	go vet ./...

clean:
	cargo clean
	rm -rf bin
