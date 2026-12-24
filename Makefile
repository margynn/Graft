SHELL := bash


.DEFAULT_GOAL := help

.PHONY: help all build test cover fuzz lint fmt clean _check-go _mod-tidy _vet _golangci-lint

# Show available targets
help:
	@echo "Available targets:"
	@echo "  all    - Clean, format, lint, test, and build"
	@echo "  build  - Build packages"
	@echo "  test   - Run all tests"
	@echo "  cover  - Run tests with coverage report"
	@echo "  fuzz   - Run fuzz tests (FUZZTIME=30s)"
	@echo "  lint   - Run code linters and format checks"
	@echo "  fmt    - Format code"
	@echo "  clean  - Clean build cache"

all: clean fmt lint test build

build: _check-go
	@echo "[Building] Compiling project..."
	@go build ./...
	@echo "[Success] Build OK"

test: _check-go
	@echo "[Testing] Running all tests..."
	@go test -race ./...
	@echo "[Success] Tests completed successfully"

cover: _check-go
	@echo "[Testing] Running tests with coverage..."
	@go test -race -coverpkg=github.com/margynn/graft/core -coverprofile=/tmp/coverage.out ./...
	@go tool cover -func=/tmp/coverage.out | tail -1
	@go tool cover -html=/tmp/coverage.out

FUZZTIME ?= 5s
fuzz: _check-go
	@echo "[Fuzzing] Running fuzz tests ($(FUZZTIME) each)..."
	@for pkg in $$(go list ./...); do \
		for f in $$(go test -list '^Fuzz' $$pkg 2>/dev/null | grep '^Fuzz'); do \
			echo "[Fuzzing] $$pkg $$f"; \
			go test -run=^$$ -fuzz=^$$f$$ -fuzztime=$(FUZZTIME) $$pkg || exit 1; \
		done; \
	done

lint: _check-go _mod-tidy _vet _golangci-lint

fmt: _check-go
	@echo "[Formatting] Applying Go formatting..."
	@go fmt ./...
	@echo "[Success] Code formatted"

clean:
	@echo "[Cleaning] Removing binaries and temporary files..."
	-@go clean 2>/dev/null || true
	-@rm -f coverage.out

	@echo "[Success] Cleaned binaries"

_check-go:
	@command -v go >/dev/null 2>&1 || { echo "[Error] Go is not installed"; exit 1; }

_mod-tidy:
	@echo "[Linting] Tidying modules..."
	@go mod tidy && echo "[Success] Modules are up to date" || { echo "[Warning] Could not tidy modules"; exit 1; }

_vet:
	@echo "[Linting] Running go vet..."
	@go vet ./... && echo "[Success] Go vet passed" || { echo "[Error] Go vet failed"; exit 1; }

_golangci-lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		echo "[Linting] Running golangci-lint..."; \
		golangci-lint run ./... && echo "[Success] Golangci-lint passed" || { echo "[Error] Golangci-lint found issues"; exit 1; }; \
	else \
		echo "[Warning] golangci-lint is not installed, skipping"; \
	fi
