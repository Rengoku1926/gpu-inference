COMPOSE := docker compose -f deploy/docker-compose.yml
TEST_DATABASE_URL ?= postgres://gpu:gpu@localhost:5433/gpu_test?sslmode=disable

.PHONY: up down reset migrate run agent dev build test test-integration test-db lint fmt docker stack monitor bench psql redis-cli

up: ## start postgres and redis
	$(COMPOSE) up -d --wait postgres redis

down: ## stop everything, keep data
	$(COMPOSE) --profile app --profile monitoring down

reset: ## stop everything and delete all data
	$(COMPOSE) --profile app --profile monitoring down -v

migrate: ## apply database migrations
	go run ./cmd/migrate

run:
	go run ./cmd/server

agent: ## worker agent for a local model server (reads .env.agent)
	go run ./cmd/workeragent

dev: ## hot reload with air
	air

build:
	go build -o bin/server ./cmd/server
	go build -o bin/migrate ./cmd/migrate
	go build -o bin/workeragent ./cmd/workeragent
	go build -o bin/simengine ./cmd/simengine
	go build -o bin/bench ./cmd/bench

test: ## unit tests (integration tests skip without a database)
	go test -race ./...

test-db: ## create the throwaway test database if missing
	@$(COMPOSE) exec -T postgres psql -U gpu -d gpu -tAc "SELECT 1 FROM pg_database WHERE datname = 'gpu_test'" | grep -q 1 \
		|| $(COMPOSE) exec -T postgres createdb -U gpu gpu_test

test-integration: up test-db ## all tests, including the ones against Postgres
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" go test -race -count=1 ./...

lint:
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	go vet ./...

fmt:
	gofmt -w .

docker: ## build the production image
	docker build -t gpu-inference:dev .

stack: ## run the whole stack in docker (migrate, then server)
	$(COMPOSE) --profile app up -d --build --wait

monitor: ## prometheus on :9090, grafana on :3001
	$(COMPOSE) --profile monitoring up -d prometheus grafana

bench: ## load test, e.g. make bench ARGS="run -model gemma -concurrency 1,2,4 -out results/a.json"
	@go run ./cmd/bench $(ARGS)

psql:
	psql "postgres://gpu:gpu@localhost:5433/gpu?sslmode=disable"

redis-cli:
	$(COMPOSE) exec redis redis-cli
