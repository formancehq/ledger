FROM alpine:latest
RUN apk --no-cache add ca-certificates tzdata bash bash-completion && \
    sed -i 's|/bin/ash|/bin/bash|' /etc/passwd
ENV TZ=UTC
ENV PATH=$PATH:/app
SHELL ["/bin/bash", "-c"]
WORKDIR /app
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/ledger-server .
COPY LICENSE /usr/share/licenses/ledger/LICENSE
COPY internal/storage/wal/etcdwal/LICENSE /usr/share/licenses/ledger/etcd-wal/LICENSE
COPY $TARGETPLATFORM/ledgerctl .
COPY $TARGETPLATFORM/ledger-pebble .
RUN mkdir -p /usr/share/bash-completion/completions && \
    ./ledgerctl completion bash > /usr/share/bash-completion/completions/ledgerctl
ENTRYPOINT ["./ledger-server"]
