.PHONY: test test-race vet lint fuzz-short fmt

test:
	go test -v -count=1 ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

lint:
	golangci-lint run ./...

fuzz-short:
	go test -fuzz=FuzzDecodeEntry -fuzztime=5s ./internal/raft

fmt:
	gofmt -s -w .
