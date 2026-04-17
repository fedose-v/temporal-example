.PHONY: up down worker api test test-race lint tidy

up:
	docker-compose up -d

down:
	docker-compose down

worker:
	TEMPORAL_HOST_PORT=localhost:7233 \
	TEMPORAL_NAMESPACE=default \
	go run ./cmd/worker

api:
	TEMPORAL_HOST_PORT=localhost:7233 \
	TEMPORAL_NAMESPACE=default \
	API_ADDR=:8081 \
	go run ./cmd/api

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

lint:
	golangci-lint run ./...

tidy:
	go mod tidy
