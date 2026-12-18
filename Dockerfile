FROM golang:1.27.3-alpine AS base
ARG GOARCH
ARG GOOS
ARG BUILD_TAGS=""
WORKDIR /build
RUN apk add --no-cache git make
COPY go.mod go.sum ./
COPY pkg/client/v3/go.mod pkg/client/v3/go.sum pkg/client/v3/
COPY pkg/proto/v3/go.mod pkg/proto/v3/go.sum pkg/proto/v3/
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go mod download
ENV CGO_ENABLED=0
COPY main.go .
COPY internal internal
COPY cmd cmd
COPY pkg pkg

FROM base AS build-server
ARG GOARCH
ARG GOOS
ARG BUILD_TAGS
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go build -tags "${BUILD_TAGS}" -o ledger-server .

FROM base AS build-ledgerctl
ARG GOARCH
ARG GOOS
ARG BUILD_TAGS
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    go build -tags "${BUILD_TAGS}" -o ledgerctl ./cmd/ledgerctl && \
    go build -tags "${BUILD_TAGS}" -o ledger-pebble ./cmd/ledger-pebble

FROM alpine:latest
RUN apk --no-cache add ca-certificates tzdata bash bash-completion && \
    sed -i 's|/bin/ash|/bin/bash|' /etc/passwd
ENV TZ=UTC
ENV PATH=$PATH:/app
SHELL ["/bin/bash", "-c"]
WORKDIR /app
COPY --from=build-server /build/ledger-server .
COPY LICENSE /usr/share/licenses/ledger/LICENSE
COPY internal/storage/wal/etcdwal/LICENSE /usr/share/licenses/ledger/etcd-wal/LICENSE
COPY --from=build-ledgerctl /build/ledgerctl .
COPY --from=build-ledgerctl /build/ledger-pebble .
RUN mkdir -p /usr/share/bash-completion/completions && \
    ./ledgerctl completion bash > /usr/share/bash-completion/completions/ledgerctl
ENTRYPOINT ["./ledger-server"]
