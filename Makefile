.PHONY: default

default: run

init:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
	go install golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@v0.53.0

clean:
	rm -rf ./build
	rm -rf mocks

linter:
	fieldalignment -fix ./...
	golangci-lint run -c .golangci.yml --timeout=5m -v --fix

lint:
	golangci-lint run -c .golangci.yml --timeout=5m -v

run:
	go run main.go

compose:
	docker compose up --wait --build --force-recreate --remove-orphans

tidy:
	go mod tidy
	cd example/default-mapper && go mod tidy && cd ../..
	cd example/simple && go mod tidy && cd ../..
	cd example/doc-update && go mod tidy && cd ../..
	cd example/script-update && go mod tidy && cd ../..
	cd example/simple-logger && go mod tidy && cd ../..
	cd example/simple-sink-response-handler && go mod tidy && cd ../..
	cd example/simple-rejection-log-sink-response-handler && go mod tidy && cd ../..
	cd example/struct-config && go mod tidy && cd ../..
	cd example/grafana && go mod tidy && cd ../..
	cd test/integration && go mod tidy && cd ../..