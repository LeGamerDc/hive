.PHONY: lint test bench

BENCH ?= .
BENCHTIME ?= 2s
BENCHCOUNT ?= 1
BENCHTIMEOUT ?= 10m
# BENCHSHORT ?= -short

lint:
ifdef p
	@echo "Running lint on directory: $(p)"
	golangci-lint run -c .golangci.yml --timeout=10m ./$(p)/...
else
	@echo "Running full lint check"
	golangci-lint run -c .golangci.yml --timeout=10m
endif

TIMEOUT ?= 5m

test:
ifdef p
	@echo "Running tests on directory: $(p)"
	go test -v -race -cover -count=1 -timeout=$(TIMEOUT) ./$(p)/...
else
	@echo "Running full test suite"
	go test -race -cover -count=1 -timeout=$(TIMEOUT) ./...
endif

bench:
	@echo "Running benchmarks: bench=$(BENCH), benchtime=$(BENCHTIME), count=$(BENCHCOUNT), timeout=$(BENCHTIMEOUT), short=$(BENCHSHORT)"
	cd tests/benchmark && go test -bench=$(BENCH) -benchmem -run='^$$' -benchtime=$(BENCHTIME) -count=$(BENCHCOUNT) -timeout=$(BENCHTIMEOUT) $(BENCHSHORT) ./...
