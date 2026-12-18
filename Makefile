.PHONY: tools proto infra-up infra-down infra-logs obs-up obs-down migrate migrate-status m1-up m1-down m1-status cluster-up cluster-down cluster-ps cli-build bench chaos e2e test test-arch verify web-install web-build web-test sdk-test m8-drills m9-interop security-check m10-drill

TOOLS_BIN := $(CURDIR)/.tools/bin
COMPOSE_INFRA := docker compose -f deployments/compose/docker-compose.infra.yml
COMPOSE_CLUSTER := docker compose -f deployments/compose/docker-compose.infra.yml -f deployments/compose/docker-compose.cluster.yml

tools:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install github.com/bufbuild/buf/cmd/buf@v1.50.0
	GOBIN=$(TOOLS_BIN) go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
	GOBIN=$(TOOLS_BIN) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

proto:
	@if [ ! -x "$(TOOLS_BIN)/buf" ]; then $(MAKE) tools; fi
	@if [ ! -x "$(CURDIR)/web/node_modules/.bin/protoc-gen-es" ]; then $(MAKE) web-install; fi
	$(TOOLS_BIN)/buf generate

infra-up:
	$(COMPOSE_INFRA) up -d

infra-down:
	$(COMPOSE_INFRA) down

infra-logs:
	$(COMPOSE_INFRA) logs -f

obs-up:
	$(COMPOSE_INFRA) --profile obs up -d

obs-down:
	$(COMPOSE_INFRA) --profile obs stop prometheus grafana jaeger

migrate:
	./scripts/migrate.sh

migrate-status:
	./scripts/migrate.sh --status

m1-up:
	./scripts/dev-m1.sh up

m1-down:
	./scripts/dev-m1.sh down

m1-status:
	./scripts/dev-m1.sh status

cluster-up:
	$(COMPOSE_CLUSTER) up -d --build

cluster-down:
	$(COMPOSE_CLUSTER) down

cluster-ps:
	$(COMPOSE_CLUSTER) ps

cli-build:
	go build -o bin/cli-bench ./clients/cli-bench

bench:
	go run ./clients/cli-bench bench --pairs 10 --msgs 20 --output table

chaos:
	go run ./clients/cli-bench chaos --gw2-chaos-url http://127.0.0.1:8882/debug/chaos/drop-seq

e2e:
	go test -tags=e2e -v -count=1 ./tests/e2e/...

test:
	go test -race ./...

test-arch:
	go test -v ./pkg/archtest/...

verify:
	go vet ./... && go test -race ./... && (cd sdk/ts && npm run typecheck && npm test && npm run build) && (cd web && npm run typecheck && npm run test && npm run build)

sdk-test:
	go test -race ./sdk/go/... && (cd sdk/ts && npm run typecheck && npm test && npm run build)

m8-drills:
	./scripts/m8-ha-drills.sh

m9-interop:
	./scripts/m9-sdk-interop.sh

security-check:
	./scripts/security-check.sh

m10-drill:
	./scripts/m10-release-drill.sh

web-install:
	cd web && npm install

web-build:
	cd web && npm run build

web-test:
	cd web && npm run test
