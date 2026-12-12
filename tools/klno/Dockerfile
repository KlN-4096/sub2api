ARG GO_VERSION
FROM node:24-bookworm-slim AS node
FROM docker:cli AS docker
FROM golang:${GO_VERSION}-bookworm
COPY --from=node /usr/local/ /usr/local/
COPY --from=docker /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-venv make openssl \
    && python3 -m venv /opt/ci && /opt/ci/bin/pip install --no-cache-dir PyYAML==6.0.3 \
    && npm install -g pnpm@9.15.9 \
    && go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0 \
    && go install golang.org/x/vuln/cmd/govulncheck@latest
ENV PATH="/opt/ci/bin:${PATH}" CI=true GOTOOLCHAIN=local
WORKDIR /src
