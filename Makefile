SHELL := /bin/bash
GO ?= go
BIN_DIR := bin
GOLANGCI_LINT_VERSION := $(shell tr -d '[:space:]' < .golangci-lint-version 2>/dev/null || echo v2.1.6)

.DEFAULT_GOAL := help

.PHONY: help fmt fmt-check vet lint complexity install-lint test test-race budgets bench-smoke build run check clean

help: ## Show available Makefile targets
	@echo "Seamline — Resumable AI Stream Broker"
	@echo ""
	@echo "Usage: make <target>"
	@echo ""
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format all Go source files with gofmt
	gofmt -w .

fmt-check: ## Verify all Go files are formatted with gofmt
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo "The following Go files must be formatted with 'make fmt' (gofmt):"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

vet: ## Run go vet static analysis across all packages
	$(GO) vet ./...

lint: ## Run golangci-lint using .golangci.yml (includes gocognit <= 15 gate)
	@if ! command -v golangci-lint >/dev/null 2>&1; then \
		echo "golangci-lint not found. Run 'make install-lint' to install $(GOLANGCI_LINT_VERSION)."; \
		exit 1; \
	fi
	golangci-lint run --timeout 5m --verbose ./...

complexity: ## Verify cognitive complexity (gocognit <= 15) on non-test Go functions
	@if ! command -v golangci-lint >/dev/null 2>&1; then \
		echo "golangci-lint not found. Run 'make install-lint' to install $(GOLANGCI_LINT_VERSION)."; \
		exit 1; \
	fi
	golangci-lint run --enable-only gocognit ./...

install-lint: ## Install pinned golangci-lint version from .golangci-lint-version
	$(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

test: ## Run unit and integration tests
	$(GO) test -count=1 -v ./...

test-race: ## Run tests with Go race detector enabled (-count=2)
	$(GO) test -race -count=2 -v ./...

budgets: ## Check allocation, goroutine and memory budgets without -race (sync.Pool drops items under -race)
	$(GO) test -count=1 -run Budget ./...

bench-smoke: ## Run every benchmark once so none of them rots
	$(GO) test -run='^$$' -bench=. -benchtime=1x ./...

build: ## Build static seamline and simworker binaries (CGO_ENABLED=0) into ./bin
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 $(GO) build -trimpath -o $(BIN_DIR)/seamline ./cmd/seamline
	CGO_ENABLED=0 $(GO) build -trimpath -o $(BIN_DIR)/simworker ./cmd/simworker

run: ## Start Seamline server on :8080
	$(GO) run ./cmd/seamline --addr :8080

check: fmt-check vet lint test-race budgets bench-smoke build ## Run mandatory pre-PR verification gate (fmt-check + vet + lint + test-race + budgets + bench-smoke + build)

clean: ## Remove compiled ./bin artifacts
	rm -rf $(BIN_DIR)
