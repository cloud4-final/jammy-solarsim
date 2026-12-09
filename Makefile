VERSION := $(shell git describe --always 2>/dev/null || printf dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: build test vet dist

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o solarsim .

test:
	go test -race ./...

vet:
	go vet ./...

dist:
	mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o dist/solarsim-linux-amd64 .
