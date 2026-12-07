FROM alpine:latest
RUN apk --no-cache add ca-certificates tzdata bash bash-completion && \
    sed -i 's|/bin/ash|/bin/bash|' /etc/passwd
ENV TZ=UTC
ENV PATH=$PATH:/app
SHELL ["/bin/bash", "-c"]
WORKDIR /app
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/ledger-server .
COPY $TARGETPLATFORM/ledgerctl .
COPY $TARGETPLATFORM/ledger-pebble .
RUN mkdir -p /usr/share/bash-completion/completions && \
    ./ledgerctl completion bash > /usr/share/bash-completion/completions/ledgerctl
ENTRYPOINT ["./ledger-server"]
