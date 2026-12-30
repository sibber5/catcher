.PHONY: test lint nilaway vuln deadcode build-arm64 build-amd64

MODULE := github.com/sibber5/catcher/services/relay
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X $(MODULE)/internal/version.Version=$(VERSION) -X $(MODULE)/internal/version.Commit=$(COMMIT) -X $(MODULE)/internal/version.BuildDate=$(BUILD_DATE)

test:
	go test -race -shuffle=on -count=1 -vet=all ./...

lint:
	golangci-lint run --config ../../.golangci.yaml ./...

nilaway:
	go install go.uber.org/nilaway/cmd/nilaway@f5f3f0eff7a5fe111ca043cd142b3aea4d326ef1
	nilaway -include-pkgs="$(MODULE)" ./...

vuln:
	govulncheck ./...

deadcode:
	@out=$$(deadcode -test ./... 2>&1) || { printf '%s\n' "$$out"; exit 1; }; \
	if [ -n "$$out" ]; then \
		printf '%s\n' "$$out"; \
		exit 1; \
	fi

build-arm64:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/catcher-relay-linux-arm64 ./cmd/catcher-relay
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/spike1-probe-linux-arm64 ./cmd/spike1-probe

build-amd64:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/catcher-relay-linux-amd64 ./cmd/catcher-relay
