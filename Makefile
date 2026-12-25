REVISION := $(shell git describe --always --dirty 2>/dev/null || echo unknown)

.PHONY: default
default: docker-volumes run ## Init docker volumes, start mongo and replicator

.PHONY: build
build:
	go mod tidy
	go mod vendor
	go build -ldflags "-X main.revision=$(REVISION)" -o bin/mongo-replicator ./cmd/mongo-replicator

.PHONY: panel-demo
panel-demo: ## Build panel demo with mock status
	go build -o bin/mongo-replicator-panel ./cmd/panel-demo

.PHONY: lint
lint:
	docker compose run --rm --no-deps linter /bin/sh -c "\
		CGO_ENABLED=1 golangci-lint run ./... -c .golangci.yml -v"

.PHONY: test
test:
	docker compose run --rm --no-deps app /bin/sh -c "\
		CGO_ENABLED=1 go test -race -v -timeout=\"300s\" ./..."

# -count=1: otherwise go-build-cache returns (cached) without contacting MongoDB
# -p 1: packages do not run in parallel: the tests share the clusters, and the lease tests
# are sensitive to timing and load
.PHONY: test-integration
test-integration:
	docker compose run --rm app /bin/sh -c "\
		CGO_ENABLED=1 go test -count=1 -race -v -p 1 -timeout=\"600s\" -tags integration ./..."

# copy-schema.js of the rehearsal stand: fixture on mongo-src, copy on mongo-dst,
# verify --schema-only with exit code 0
.PHONY: test-copy-schema
test-copy-schema:
	./deploy/rehearsal/test-copy-schema.sh

# without --start-ts and without a checkpoint, Run returns ErrNoStartPoint
.PHONY: run
run:
	docker compose run --rm app /bin/sh -c "\
		go run -ldflags \"-X main.revision=$(REVISION)\" ./cmd/mongo-replicator --log-level debug --db test --start-ts \$$(date +%s)"

# mongo images declare VOLUME /data/db: without -v, anonymous volumes are left behind
.PHONY: down
down:
	docker compose down -v

.PHONY: docker-volumes
docker-volumes: ## Create docker cache volumes
	docker volume create go-build-cache
	docker volume create go-lint-cache
