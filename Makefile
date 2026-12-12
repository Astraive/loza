# Generated protobuf files are committed under gen/go/loza/core.
.PHONY: bootstrap proto-tools proto lint clean check-proto fmt fmt-check \
	hooks-install lint-go lint-py lint-rs lint-js lint-proto lint-docs lint-workflows lint-all fmt-all

PROTO_DIR := proto
SPEC_DIR := spec
GEN_DIR := gen/go
GOBIN_DIR := $(shell go env GOPATH)/bin
GOPATH_INCLUDE := $(shell go env GOPATH)/include
export PATH := $(GOBIN_DIR):$(PATH)

PROTOC_VERSION := 34.1
PROTOC_GEN_GO_VERSION := 1.36.11
PROTOC_GEN_GO_GRPC_VERSION := 1.6.2

PROTO_INCLUDES := -I $(PROTO_DIR) -I /usr/include
ifneq ($(wildcard $(GOPATH_INCLUDE)/google/protobuf/timestamp.proto),)
PROTO_INCLUDES += -I $(GOPATH_INCLUDE)
endif

# Regenerate committed outputs with pinned tools and build the generated module.
bootstrap:
	@./scripts/bootstrap.sh

# Ensure all code generators match the pinned versions before generation.
# SHA-256 digests are the published digest fields for the protoc v$(PROTOC_VERSION) release assets.
proto-tools:
	@set -eu; \
		actual=""; \
		if command -v protoc >/dev/null 2>&1; then \
			actual="$$(protoc --version 2>/dev/null || true)"; \
		fi; \
		if [ "$$actual" != "libprotoc $(PROTOC_VERSION)" ]; then \
			os=$$(uname -s); \
			arch=$$(uname -m); \
			case "$$os/$$arch" in \
				Linux/x86_64) platform=linux-x86_64; sha256=af27ea66cd26938fe48587804ca7d4817457a08350021a1c6e23a27ccc8c6904 ;; \
				Linux/aarch64) platform=linux-aarch_64; sha256=31c5e9e3c7bf013cf41fb97765ee255c140024a6b175b6cc9b64beddd7c23ba7 ;; \
				Darwin/x86_64) platform=osx-x86_64; sha256=ab124429c1f49951f03b6c0c0e911fec04e2c7c20de5c935e0cde7353bbd016c ;; \
				Darwin/arm64|Darwin/aarch64) platform=osx-aarch_64; sha256=2c7e92b8b578916937df132b3032e2e8e6c170862ecf7a8333094a6f3d03650c ;; \
				*) echo "Unsupported protoc bootstrap platform: $$os/$$arch" >&2; exit 1 ;; \
			esac; \
			echo "Installing protoc $(PROTOC_VERSION) for $$platform"; \
			tmp=$$(mktemp -d); \
			trap 'rm -rf "$$tmp"' EXIT; \
			curl -fsSL "https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$$platform.zip" -o "$$tmp/protoc.zip"; \
			if command -v sha256sum >/dev/null 2>&1; then \
				printf '%s  %s\n' "$$sha256" "$$tmp/protoc.zip" | sha256sum -c -; \
			elif command -v shasum >/dev/null 2>&1; then \
				printf '%s  %s\n' "$$sha256" "$$tmp/protoc.zip" | shasum -a 256 -c -; \
			else \
				echo "No SHA-256 checksum utility found (need sha256sum or shasum)" >&2; exit 1; \
			fi; \
			unzip -oq "$$tmp/protoc.zip" -d "$$(go env GOPATH)"; \
		fi
	@set -eu; \
		actual=""; \
		if command -v protoc-gen-go >/dev/null 2>&1; then \
			actual="$$(protoc-gen-go --version 2>/dev/null || true)"; \
		fi; \
		if [ "$$actual" != "protoc-gen-go v$(PROTOC_GEN_GO_VERSION)" ]; then \
			go install google.golang.org/protobuf/cmd/protoc-gen-go@v$(PROTOC_GEN_GO_VERSION); \
		fi
	@set -eu; \
		actual=""; \
		if command -v protoc-gen-go-grpc >/dev/null 2>&1; then \
			actual="$$(protoc-gen-go-grpc --version 2>/dev/null || true)"; \
		fi; \
		if [ "$$actual" != "protoc-gen-go-grpc $(PROTOC_GEN_GO_GRPC_VERSION)" ]; then \
			go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v$(PROTOC_GEN_GO_GRPC_VERSION); \
		fi

# Generate Go protobuf code; generated outputs remain tracked in clean clones.
proto: proto-tools
	@mkdir -p $(GEN_DIR)/loza/core
	protoc $(PROTO_INCLUDES) \
		--go_out=$(GEN_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(GEN_DIR) --go-grpc_opt=paths=source_relative \
		proto/loza/core/event.proto \
		proto/loza/core/ingest.proto \
		proto/loza/core/collector.proto \
		proto/loza/core/cortex.proto

fmt:
	gofmt -w .

fmt-check:
	bash scripts/fmt-check.sh

fmt-all:
	gofmt -w .
	cd sdks/py && ruff format src/loza/ tests/
	cd sdks/rs && cargo fmt
	cd sdks/js && bun run format
	cd clients/javascript && bun run format

hooks-install:
	pre-commit install

lint: lint-proto

lint-go:
	bash scripts/fmt-check.sh
	cd sdks/go && golangci-lint run

lint-py:
	cd sdks/py && ruff check src/loza/ tests/
	cd sdks/py && ruff format --check src/loza/ tests/

lint-rs:
	cd sdks/rs && cargo fmt --check
	cd sdks/rs && cargo clippy --all-targets --all-features -- -D warnings

lint-js:
	cd sdks/js && bun run lint && bun run format:check && bun run typecheck
	cd clients/javascript && bun run lint && bun run format:check && bun run typecheck

lint-proto:
	cd $(PROTO_DIR) && buf lint
	cd $(SPEC_DIR) && buf lint

lint-docs:
	python3 scripts/check_docs_versions.py
	bash scripts/lint-docs.sh

lint-workflows:
	python3 scripts/check-workflow-security.py

lint-all: lint-go lint-py lint-rs lint-js lint-proto lint-docs lint-workflows

clean:
	rm -f $(GEN_DIR)/loza/core/*.pb.go $(GEN_DIR)/loza/core/*_grpc.pb.go

# Verify committed outputs match generated output, restoring them after checks.
check-proto:
	@bash scripts/check-proto-sync.sh
