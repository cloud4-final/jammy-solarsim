.PHONY: build test vet dist

build:
	go build -trimpath -o solarsim .

test:
	go test -race ./...

vet:
	go vet ./...

dist:
	mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o dist/solarsim-linux-amd64 .
