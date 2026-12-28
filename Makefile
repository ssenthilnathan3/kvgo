.PHONY: test test-race vet check build

build:
	go build ./cmd/server

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

check: test test-race vet
