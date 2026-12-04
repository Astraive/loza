# Generated protobuf files are committed under gen/go/loza/core.
.PHONY: bootstrap proto-tools proto lint clean check-proto fmt fmt-check

PROTO_DIR := proto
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
				Linux/x86_64) platform=linux-x86_64 ;; \
				Linux/aarch64) platform=linux-aarch_64 ;; \
				Darwin/x86_64) platform=osx-x86_64 ;; \
				Darwin/arm64|Darwin/aarch64) platform=osx-aarch_64 ;; \
				*) echo "Unsupported protoc bootstrap platform: $$os/$$arch" >&2; exit 1 ;; \
			esac; \
			echo "Installing protoc $(PROTOC_VERSION) for $$platform"; \
			tmp=$$(mktemp -d); \
			trap 'rm -rf "$$tmp"' EXIT; \
			curl -fsSL "https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$$platform.zip" -o "$$tmp/protoc.zip"; \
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

lint:
	cd $(PROTO_DIR) && buf lint

clean:
	rm -f $(GEN_DIR)/loza/core/*.pb.go $(GEN_DIR)/loza/core/*_grpc.pb.go

# Verify committed outputs match generated output, restoring them after checks.
check-proto:
	@bash scripts/check-proto-sync.sh
