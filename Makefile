.PHONY: build test race bench demo clean

build:
	go build -o bin/dfs ./cmd/dfs

test:
	go test ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run '^$$' -bench . -benchtime 5x ./internal/cluster/

demo:
	./scripts/demo.sh

clean:
	rm -rf bin data demo
