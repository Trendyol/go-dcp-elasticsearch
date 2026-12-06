.PHONY: default init clean linter lint lint-changed fmt test test-integration coverage build-examples compose compose-down tidy

default: init

init:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
	go install golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@v0.53.0

clean:
	rm -rf ./build ./mocks coverage.out coverage.txt coverage.html

linter:
	fieldalignment -fix ./...
	golangci-lint run -c .golangci.yml --timeout=5m -v --fix

lint:
	golangci-lint run -c .golangci.yml --timeout=5m -v
	(cd test/integration && golangci-lint run --config=../../.golangci.yml --timeout=5m -v .)

lint-changed:
	golangci-lint run -c .golangci.yml --new-from-rev=HEAD --timeout=5m

fmt:
	golangci-lint fmt -c .golangci.yml

test:
	go test -race -count=1 ./...

test-integration:
	(cd test/integration && go test -v -race -count=1 -timeout=10m .)

coverage:
	go test -race -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

build-examples:
	@for dir in example/*; do \
		[ -f "$$dir/go.mod" ] || continue; \
		echo "Building $$dir"; \
		(cd "$$dir" && go build -o /dev/null ./...) || exit 1; \
	done

compose:
	docker compose up --wait --build --force-recreate --remove-orphans

compose-down:
	docker compose down -v --remove-orphans

tidy:
	go mod tidy
	@for dir in example/* test/integration; do \
		[ -f "$$dir/go.mod" ] || continue; \
		(cd "$$dir" && go mod tidy) || exit 1; \
	done
