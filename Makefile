.PHONY: proto build test

# Regenerate transport/pb from proto/chainlog.proto. Needs protoc, plus these
# two plugins in $(go env GOPATH)/bin:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
GOBIN := $(shell go env GOPATH)/bin

proto:
	PATH="$(GOBIN):$(PATH)" protoc \
		--proto_path=proto \
		--go_out=transport/pb --go_opt=paths=source_relative \
		--go-grpc_out=transport/pb --go-grpc_opt=paths=source_relative \
		proto/chainlog.proto

build:
	go build ./...

test:
	go vet ./... && go test -race ./...
