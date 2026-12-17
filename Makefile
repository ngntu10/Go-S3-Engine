SHELL := /bin/zsh
GO ?= go
DATABASE_URL ?= postgres://s3engine:s3engine@localhost:5432/s3engine?sslmode=disable

.PHONY: help build test test-race lint fmt proto up down cluster-up cluster-down migrate-up migrate-down run crash-test

help:
	@echo "Available targets:"
	@echo "  make build        - Build s3server, storagenode, and crash-harness binaries into bin/"
	@echo "  make test         - Run unit tests"
	@echo "  make test-race    - Run unit tests with race detector"
	@echo "  make fmt          - Format all Go files"
	@echo "  make proto        - Generate Go gRPC/Protobuf code from proto/"
	@echo "  make up           - Start PostgreSQL, Prometheus, Grafana via Docker Compose"
	@echo "  make down         - Stop local Docker Compose stack"
	@echo "  make cluster-up   - Build & start full 3-node replicated cluster + gateway via Docker Compose"
	@echo "  make cluster-down - Stop full 3-node cluster stack"
	@echo "  make migrate-up   - Run goose SQL migrations up"
	@echo "  make migrate-down - Roll back latest goose SQL migration"
	@echo "  make run          - Run s3server with GOMEMLIMIT=512MiB"

build:
	@mkdir -p bin
	$(GO) build -o bin/s3server ./cmd/s3server
	$(GO) build -o bin/storagenode ./cmd/storagenode
	$(GO) build -o bin/crash-harness ./cmd/crash-harness

test:
	$(GO) test -v ./...

test-race:
	$(GO) test -race -count=1 ./...

fmt:
	$(GO) fmt ./...

proto:
	mkdir -p internal/blob/storagepb
	protoc -I proto/storage/v1 \
		--go_out=internal/blob/storagepb --go_opt=paths=source_relative \
		--go-grpc_out=internal/blob/storagepb --go-grpc_opt=paths=source_relative \
		proto/storage/v1/storage.proto

up:
	docker compose up -d

down:
	docker compose --profile cluster down

cluster-up:
	docker compose --profile cluster up -d --build

cluster-down:
	docker compose --profile cluster down

migrate-up:
	goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	GOMEMLIMIT=512MiB $(GO) run ./cmd/s3server
