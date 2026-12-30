export GOTOOLCHAIN := go1.27.5
GOLANGCI := golangci/golangci-lint:v2.14.0
GO_INPUTS := $(wildcard .golangci.yml go.mod go.sum cmd internal migrations)
LINTER = docker run --rm -w /app -e GOTOOLCHAIN=local \
	$(foreach path,$(GO_INPUTS),-v "$(CURDIR)/$(path):/app/$(path):$(ACCESS)")

.PHONY: check lint test fix gofix
check: lint test
	go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12

lint: ACCESS = ro
lint:
	go mod tidy -diff
	docker run --rm -i hadolint/hadolint:v2.15.1 < Dockerfile
	POSTGRES_PASSWORD=mock docker compose --env-file /dev/null -f compose.yaml config --quiet
	go fix -diff ./...
	go vet ./...
	$(LINTER) -v orpheus-b24-v2-mod:/go/pkg/mod -v orpheus-b24-v2-lint:/root/.cache \
		$(GOLANGCI) golangci-lint run ./...
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
	go build ./...
	@unused=$$(go run golang.org/x/tools/cmd/deadcode@v0.54.0 -test ./...) && { test -z "$$unused" || { echo "$$unused"; exit 1; }; }

test:
	./scripts/test.sh

fix: ACCESS = rw
fix:
	$(LINTER) --user "$$(id -u):$$(id -g)" -e HOME=/tmp $(GOLANGCI) golangci-lint fmt ./...

gofix:
	go fix ./...

IMAGE ?= orpheus-b24:local
.PHONY: image smoke
image:
	docker build -t "$(IMAGE)" .

smoke: image
	./scripts/smoke.sh "$(IMAGE)"
