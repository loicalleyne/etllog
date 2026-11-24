.PHONY: help build test test-live fmt fmt-check lint tidy check proto proto-lint
.DEFAULT_GOAL := help

PKG ?= ./...
BUF ?= go run github.com/bufbuild/buf/cmd/buf@v1.75.0

help: ## List targets and their descriptions
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

build: ## Compile all packages
	go build ./...

test: ## Run tests (PKG=./<pkg>/... to narrow; default ./...)
	go test $(PKG)

test-live: ## Run live-service tests; fails unless ETLLOG_TEST_BIGQUERY_PROJECT/_DATASET are set (and ADC credentials)
	go test -v -tags live -count=1 -run Live $(PKG)

fmt: ## Format code with gofumpt
	gofumpt -w .

fmt-check: ## Fail if any file needs gofumpt formatting
	@out=$$(gofumpt -l .); if [ -n "$$out" ]; then echo "gofumpt needed:"; echo "$$out"; exit 1; fi

lint: ## Run golangci-lint
	golangci-lint run ./...

tidy: ## Run go mod tidy
	go mod tidy

proto: proto-lint ## Regenerate Go code from proto/ into etllogpb/
	$(BUF) generate

proto-lint: ## Lint .proto files with buf
	$(BUF) lint

check: fmt-check proto-lint lint test ## Pre-finish gate: fmt-check, proto-lint, lint, test
