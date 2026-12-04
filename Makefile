.PHONY: generate test lint check tools proto-check generated-check build
export GOBIN := $(CURDIR)/.tools
export PATH := $(GOBIN):$(PATH)

.tools/buf:
	go install github.com/bufbuild/buf/cmd/buf@v1.61.0
.tools/protoc-gen-go:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
.tools/protoc-gen-go-grpc:
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
.tools/mockgen:
	go install go.uber.org/mock/mockgen@v0.6.0
.tools/golangci-lint:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0

tools: .tools/buf .tools/protoc-gen-go .tools/protoc-gen-go-grpc .tools/mockgen .tools/golangci-lint

generate: .tools/buf .tools/protoc-gen-go .tools/protoc-gen-go-grpc .tools/mockgen
	buf generate
	go generate ./internal/journal

generated-check: generate
	git diff --exit-code -- pkg/grpc-api internal/journal/journalmock

proto-check: .tools/buf
	buf lint
	buf format --diff --exit-code
	@if git cat-file -e origin/main:api/nodejournal/v1/journal.proto 2>/dev/null; then \
		buf breaking --against '.git#branch=origin/main,subdir=api'; \
	fi

test:
	go test ./...
	cd pkg/grpc-api && go test ./...

lint: .tools/golangci-lint
	golangci-lint run --timeout=10m

check: proto-check generated-check test lint
	go vet ./...
	cd pkg/grpc-api && go vet ./...

build:
	CGO_ENABLED=0 go build -trimpath -o bin/node-journal ./cmd/node-journal
