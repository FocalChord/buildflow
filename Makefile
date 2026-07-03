# Buildflow build entrypoints. `make verify` is the single-entrypoint gate
# required by goal.md §8; everything it runs is also available piecemeal.

GO        ?= go
BIN_DIR   := bin
ARTIFACTS := artifacts
VERSION   := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS   := -X github.com/buildflow-dev/buildflow/internal/version.Version=$(VERSION)

.PHONY: all build fmt lint vet test fuzz scenarios determinism contract-aws \
        test-kwok e2e verify demo release-snapshot clean check tools

all: build

build:
	$(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/buildflow ./cmd/buildflow

fmt:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

lint:
	golangci-lint run ./...

# Fast checks: what every commit must pass (goal.md §1.6).
check: fmt vet lint

test:
	$(GO) test -race ./...

# Short fuzz budget for CI; run with FUZZTIME=5m locally for a longer soak.
FUZZTIME ?= 20s
fuzz:
	$(GO) test -race -run=^$$ -fuzz=FuzzOrderBook -fuzztime=$(FUZZTIME) ./internal/orderbook
	$(GO) test -race -run=^$$ -fuzz=FuzzGuard -fuzztime=$(FUZZTIME) ./internal/contracts
	$(GO) test -race -run=^$$ -fuzz=FuzzFaultStorm -fuzztime=$(FUZZTIME) ./internal/scenario

# Full scenario suite of goal.md §5 with invariants I1-I6 on every run.
scenarios: build
	$(BIN_DIR)/buildflow sim run --all --scenarios ./scenarios --check-determinism

determinism: build
	$(BIN_DIR)/buildflow sim run --all --scenarios ./scenarios --check-determinism --seeds 3

contract-aws:
	$(GO) test -race -count=1 ./internal/provider/aws/... ./internal/provider/fakeaws/...

test-kwok:
	$(GO) test -race -count=1 -tags e2e_kwok -timeout 15m ./test/kwok/...

e2e: build
	$(GO) test -race -count=1 -tags e2e_local -timeout 20m ./test/e2e/...

# The single entrypoint required by goal.md §8.1.
verify: check test fuzz scenarios contract-aws test-kwok e2e
	@echo "VERIFY: all gates green"

demo: build
	$(BIN_DIR)/buildflow demo

release-snapshot:
	goreleaser release --snapshot --clean --skip=publish

clean:
	rm -rf $(BIN_DIR) $(ARTIFACTS) dist
