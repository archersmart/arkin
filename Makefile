GOLANGCI_LINT_VERSION ?= v2.12.2

.PHONY: help setup-ci-env fmt-check validate-ci validate build test test-postgres bench

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

setup-ci-env: ## Install pinned golangci-lint if not already present
	@if ! command -v golangci-lint >/dev/null 2>&1; then \
		echo "Installing golangci-lint $(GOLANGCI_LINT_VERSION)..."; \
		go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION); \
	fi

fmt-check: ## Verify all Go source files are gofmt-formatted
	@unformatted=$$(gofmt -l pkg/); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

validate-ci: ## Verify go.mod/go.sum and generated files are tidy and clean
	go generate ./...
	go mod tidy
	@if [ -n "$$(git status --porcelain --untracked-files=no)" ]; then \
		git status --porcelain --untracked-files=no; \
		echo "Encountered dirty repo after go generate / go mod tidy!"; \
		exit 1; \
	fi

validate: ## Run go vet and golangci-lint
	go vet ./...
	golangci-lint run

build: ## Compile all packages
	go build ./...

test: ## Run full test suite with race detector (SQLite)
	go test -race -count=1 ./...

test-postgres: ## Run PostgreSQL integration & LISTEN/NOTIFY tests with race detector
	KINM_TEST_DB=postgres go test -race -count=1 ./pkg/db/...

bench: ## Run 54-CRD Archer-profile benchmarks
	go test -run='^$$' -bench=. -benchmem -benchtime=200ms ./pkg/bench/...
