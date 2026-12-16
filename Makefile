ifneq (,$(wildcard ./.env))
include .env
export
endif

.PHONY: migrate migrate-up migrate-down migrate-status generate run build test test-integration test-integration-kafka lint

migrate: migrate-up

migrate-up:
	go tool goose -dir ./migrations postgres "$$DATABASE_URL" up

migrate-down:
	go tool goose -dir ./migrations postgres "$$DATABASE_URL" down-to 0

migrate-status:
	go tool goose -dir ./migrations postgres "$$DATABASE_URL" status

generate: generate-proto generate-mocks
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-o internal/generated/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml

.PHONY: generate-proto
generate-proto:
	@set -eu; plugins=$$(mktemp -d); trap 'rm -rf "$$plugins"' EXIT; \
	go build -o "$$plugins/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go; \
	go build -o "$$plugins/protoc-gen-go-grpc" google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
	PATH="$$plugins:$$PATH" protoc -I contracts/proto \
		--go_out=paths=source_relative:internal/generated \
		--go-grpc_out=paths=source_relative:internal/generated \
		--go_opt=Mpush/v1/push.proto=github.com/George1487/MalyginGeorge/internal/generated/push/v1 \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/George1487/MalyginGeorge/internal/generated/push/v1 \
		trip/v1/trip_service.proto push/v1/push.proto

.PHONY: generate-mocks
generate-mocks:
	@set -eu; plugins=$$(mktemp -d); trap 'rm -rf "$$plugins"' EXIT; \
	go build -o "$$plugins/mockgen" go.uber.org/mock/mockgen; \
	PATH="$$plugins:$$PATH" go generate ./internal/...

run:
	go run ./cmd/trip-service

build:
	go build ./...

lint:
	go tool golangci-lint run

test:
	go test -race -coverprofile=coverage.out ./...

test-integration:
	go test -race -tags=integration ./...

test-integration-kafka:
	go test -race -tags=integration -count=1 ./internal/consumer/tripcommands
