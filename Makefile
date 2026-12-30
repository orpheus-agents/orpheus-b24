export ORPHEUS_UID := $(shell id -u)
export ORPHEUS_GID := $(shell id -g)
export ORPHEUS_TOOLS_IMAGE := orpheus-b24-tools:$(shell cksum < .docker/tools/Dockerfile | awk '{print $$1 "-" $$2}')-$(ORPHEUS_UID)-$(ORPHEUS_GID)
COMPOSE = docker compose --env-file /dev/null -f compose.tools.yaml -p orpheus-b24-tools
RUN = $(COMPOSE) run --rm -T --no-deps tools

.PHONY: check tools tools-build check-user generate generate-check workflow-check lint trivy test test-core fix gofix image smoke
check: generate-check lint trivy test

check-user:
	@test "$$(id -u)" -gt 0 && test "$$ORPHEUS_UID" -gt 0 || { echo "Run make as a non-root user with a positive ORPHEUS_UID" >&2; exit 1; }

tools tools-build: check-user
tools:
	@docker image inspect "$(ORPHEUS_TOOLS_IMAGE)" >/dev/null 2>&1 || $(COMPOSE) build tools

tools-build:
	$(COMPOSE) build tools

generate: tools
	$(RUN) sqlc generate

generate-check: tools
	$(RUN) sh -ec 'dir=$$(mktemp -d); mkdir -p "$$dir/internal/store"; \
		cp -R migrations sqlc.yaml "$$dir/"; cp -R internal/store/queries "$$dir/internal/store/"; \
		cd "$$dir"; sqlc generate; diff -ru /app/internal/store/db internal/store/db'

workflow-check: tools
	$(RUN) find .github/workflows -maxdepth 1 -type f \( -name '*.yml' -o -name '*.yaml' \) -exec actionlint {} +

lint: tools workflow-check
	POSTGRES_PASSWORD=mock docker compose --env-file /dev/null -f compose.yaml config --quiet
	$(RUN) hadolint Dockerfile .docker/tools/Dockerfile
	$(RUN) go mod tidy -diff
	$(RUN) go fix -diff ./...
	$(RUN) go vet ./...
	$(RUN) golangci-lint run ./...
	$(RUN) govulncheck ./...
	$(RUN) go build ./...
	$(RUN) sh -ec 'unused=$$(deadcode -test ./...); test -z "$$unused" || { echo "$$unused"; exit 1; }'

trivy: tools
	$(RUN) trivy fs --no-progress --scanners vuln,misconfig --severity HIGH,CRITICAL --exit-code 1 \
		--db-repository ghcr.io/aquasecurity/trivy-db:2 --db-repository mirror.gcr.io/aquasec/trivy-db:2 .

test: tools
	./scripts/test.sh $(COMPOSE)

# Only this opt-in probe connects to the host's loopback API.
test-core: tools
	@test -n "$$TEST_ORPHEUS_URL" && test -n "$$TEST_ORPHEUS_API_KEY" && test -n "$$TEST_DATABASE_URL" || \
		{ echo "Set TEST_ORPHEUS_URL, TEST_ORPHEUS_API_KEY and TEST_DATABASE_URL" >&2; exit 1; }
	docker run --rm --network host -e TEST_ORPHEUS_URL -e TEST_ORPHEUS_API_KEY -e TEST_DATABASE_URL \
		-v "$(CURDIR)/go.mod:/app/go.mod:ro" -v "$(CURDIR)/go.sum:/app/go.sum:ro" \
		-v "$(CURDIR)/internal:/app/internal:ro" -v "$(CURDIR)/migrations:/app/migrations:ro" \
		-v "$(CURDIR)/workflows:/app/workflows:ro" "$(ORPHEUS_TOOLS_IMAGE)" \
		go test -count=1 -run '^TestLocalRealCore$$' -v ./internal/connector

fix: tools
	$(RUN) golangci-lint fmt ./...

gofix: tools
	$(RUN) go fix ./...

IMAGE ?= orpheus-b24:local
image:
	docker build -t "$(IMAGE)" .

smoke: tools image
	./scripts/smoke.sh "$(IMAGE)"
