COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: test itest up down fake

test:
	go test -race ./...

itest:
	go test -race -tags integration ./...

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

fake:
	go run ./cmd/fakeprovider
