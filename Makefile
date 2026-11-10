COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: test itest up down fake experiments

test:
	go test -race ./...

itest:
	go test -race -p 1 -tags integration ./...

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

fake:
	go run ./cmd/fakeprovider

# Runs every experiment and writes experiments/results/<name>.md. Needs the
# stack up (make up) and Docker for k6. See experiments/README.md.
experiments:
	bash experiments/run.sh
