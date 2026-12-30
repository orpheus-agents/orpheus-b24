FROM sqlc/sqlc:1.31.1 AS sqlc
FROM hadolint/hadolint:v2.15.1 AS hadolint
FROM golangci/golangci-lint:v2.14.0 AS lint
FROM koalaman/shellcheck:v0.11.0 AS shellcheck
FROM aquasec/trivy:0.74.0 AS trivy
FROM golang:1.27.5-bookworm
ENV GOTOOLCHAIN=local
COPY --from=sqlc /workspace/sqlc /usr/local/bin/sqlc
COPY --from=hadolint /bin/hadolint /usr/local/bin/hadolint
COPY --from=lint /usr/bin/golangci-lint /usr/local/bin/golangci-lint
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go install golang.org/x/vuln/cmd/govulncheck@v1.11.0 && \
    go install golang.org/x/tools/cmd/deadcode@v0.54.0 && \
    go install github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 && \
    python3 --version && openssl version
COPY --from=shellcheck /bin/shellcheck /usr/local/bin/shellcheck
COPY --from=trivy /usr/local/bin/trivy /usr/local/bin/trivy

ARG ORPHEUS_UID=1000
ARG ORPHEUS_GID=1000
ENV HOME=/home/orpheus
RUN mkdir -p /go/pkg/mod "$HOME/.cache" && chown -R "${ORPHEUS_UID}:${ORPHEUS_GID}" /go/pkg "$HOME"
USER ${ORPHEUS_UID}:${ORPHEUS_GID}
WORKDIR /app
CMD ["go", "test", "./..."]
