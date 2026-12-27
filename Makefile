.PHONY: generate test lint check tools generated-check build
export GOBIN := $(CURDIR)/.tools
export PATH := $(GOBIN):$(PATH)

.tools/protoc-gen-go:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
.tools/protoc-gen-go-grpc:
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
.tools/mockgen:
	go install go.uber.org/mock/mockgen@v0.6.0
.tools/golangci-lint:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0

tools: .tools/protoc-gen-go .tools/protoc-gen-go-grpc .tools/mockgen .tools/golangci-lint

generate: .tools/protoc-gen-go .tools/protoc-gen-go-grpc .tools/mockgen
	protoc -I api -I $$(dirname $$(command -v protoc))/../include \
		--go_out=pkg/grpc-api --go_opt=paths=source_relative \
		--go-grpc_out=pkg/grpc-api --go-grpc_opt=paths=source_relative \
		nodejournal/v1/journal.proto nodejournal/metrics/v1/metrics.proto nodejournal/metrics/v1/storage.proto
	go generate ./internal/journal

generated-check: generate
	git diff --exit-code -- pkg/grpc-api internal/journal/journalmock

test:
	go test ./...
	cd pkg/grpc-api && go test ./...

lint: .tools/golangci-lint
	golangci-lint run --timeout=10m

check: generated-check test lint
	go vet ./...
	cd pkg/grpc-api && go vet ./...

build:
	CGO_ENABLED=0 go build -trimpath -o bin/node-journal ./cmd/node-journal
