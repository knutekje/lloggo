.PHONY: all build test race cover lint fuzz docker loadtest clean

all: lint race cover

build:
	go build -o bin/lloggo ./cmd/lloggo

test:
	go test ./...

race:
	go test -race -count=1 ./...

cover:
	scripts/covercheck.sh

lint:
	gofmt -l . | (! grep .)
	go vet ./...
	go run honnef.co/go/tools/cmd/staticcheck@latest ./...

# Short fuzz pass over every fuzz target (seed corpora also run in `make test`).
fuzz:
	go test -run xxx -fuzz FuzzReadFrame -fuzztime 20s ./internal/protocol
	go test -run xxx -fuzz FuzzUnmarshalBodies -fuzztime 20s ./internal/protocol
	go test -run xxx -fuzz FuzzParse -fuzztime 20s ./client

docker:
	docker build -t lloggo:dev .

# Reference benchmark with resource-budget assertions (see scripts/loadtest.sh).
loadtest:
	scripts/loadtest.sh 30s

clean:
	rm -rf bin coverage.txt
