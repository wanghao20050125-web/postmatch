SHELL := /bin/bash
# Repo-local build cache unless the caller already set one (keeps the build
# hermetic and avoids depending on a possibly broken user-level cache).
export GOCACHE ?= $(CURDIR)/.cache/go-build

BIN      := bin
DB       ?= data/postmatch.db
ADDR     ?= :8080
STAGES   ?= 20:20s,50:20s,100:20s

.PHONY: all build run run-split demo test chaos bench loadtest pprof docker clean

all: test build

build:
	@mkdir -p $(BIN)
	go build -o $(BIN)/server ./cmd/server
	go build -o $(BIN)/mockdeps ./cmd/mockdeps
	go build -o $(BIN)/loadgen ./cmd/loadgen

## run: single binary with embedded chaos-enabled mocks (zero external deps)
run: build
	@mkdir -p $(dir $(DB))
	$(BIN)/server -addr $(ADDR) -db $(DB)

## run-split: mock providers as a separate process + server talking HTTP to it
run-split: build
	@mkdir -p $(dir $(DB))
	$(BIN)/mockdeps -addr :9090 & echo $$! > .mockdeps.pid
	trap 'kill $$(cat .mockdeps.pid); rm -f .mockdeps.pid' EXIT; \
	$(BIN)/server -addr $(ADDR) -db $(DB) -providers http://localhost:9090

## demo: submit a few posts (incl. duplicate + spam) to a running server
demo:
	./scripts/demo.sh

## test: vet + race detector + goleak (wired in TestMain of concurrent packages)
test:
	go vet ./...
	go vet -tags chaos ./...
	go test -race -count=1 ./...

## chaos: real-process SIGKILL mid-flight + restart; asserts 0 loss / 0 dup / checkpoint resume.
##        The in-process suite (10x dup storm, 100%/50% LLM outage, restart) runs in `make test`.
chaos:
	go test -race -count=1 -v -run 'Idempotent|Outage|HalfFailing|Restart' ./internal/app/
	go test -tags chaos -count=1 -v ./test/chaos/

## bench: micro benchmarks (vector search vs naive baseline, breaker)
bench:
	go test -run '^$$' -bench . -benchmem -count=5 ./internal/vector/ ./internal/resilience/ | tee bench.txt

## loadtest: start a fresh server, run staged open-loop load, write docs/loadtest-report.md
loadtest: build
	./scripts/loadtest.sh "$(STAGES)"

## pprof: 30s CPU profile of a running server
pprof:
	go tool pprof -http=:7070 http://localhost:8080/debug/pprof/profile?seconds=30

docker:
	docker compose up --build

clean:
	rm -rf $(BIN) data .cache bench.txt
