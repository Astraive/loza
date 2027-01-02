FROM golang:1.26.11@sha256:dd1390438221f8eeb6ac8d2c298a22a55a7212a09d2e66bee100f6103e036d62 AS builder

WORKDIR /build

# Install protoc and Go protobuf plugins for proto generation
RUN apt-get update && apt-get install -y --no-install-recommends \
        make \
        protobuf-compiler \
        libprotobuf-dev \
        g++ \
        ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2

# Copy module files and local replacement module manifests, then download deps.
COPY cortex/go.mod cortex/go.sum ./cortex/
COPY gen/go/go.mod ./gen/go/go.mod
COPY spec/go.mod ./spec/go.mod
COPY clients/go/go.mod ./clients/go/go.mod
RUN cd cortex && go mod download

# Copy the entire repo (proto/ and gen/ are needed for proto generation)
COPY . .

# Generate protobuf code from proto/loza/core/ into gen/go/loza/core/
RUN protoc -I proto -I /usr/include \
    --go_out=gen/go --go_opt=paths=source_relative \
    --go-grpc_out=gen/go --go-grpc_opt=paths=source_relative \
    proto/loza/core/event.proto \
    proto/loza/core/ingest.proto \
    proto/loza/core/collector.proto \
    proto/loza/core/cortex.proto

# Build the cortex binary
RUN cd cortex && CGO_ENABLED=1 go build -o /build/loza-cortex ./cmd/server

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /build/loza-cortex ./cortex
COPY --from=builder /build/cortex/configs ./configs

EXPOSE 9312 9313

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -f http://localhost:9312/healthz || exit 1

ENV CORTEX_SERVER_HOST=0.0.0.0
ENV CORTEX_SERVER_PORT=9312
ENV CORTEX_STORAGE_BACKEND=postgres
ENV CORTEX_LOG_LEVEL=info

RUN useradd -r -s /bin/false -u 10001 loza && chown -R loza:loza /app
USER loza

ENTRYPOINT ["/app/cortex"]
