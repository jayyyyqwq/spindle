.PHONY: build test vet fmt fuzz bench run verify docker

build:
	go build -o bin/spindle ./cmd/spindle

test:
	go test -race -cover ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

# Twenty seconds on each fuzzer. -parallel is low on purpose: every worker
# reserves memory, and a small machine runs out.
fuzz:
	go test -run '^$$' -fuzz FuzzDecodeFrame -fuzztime 20s -parallel 2 .
	go test -run '^$$' -fuzz FuzzOpenArbitraryTail -fuzztime 20s -parallel 2 .

bench:
	go test -run '^$$' -bench . -benchtime 3s -count 5 ./bench

run:
	go run ./cmd/spindle serve

verify:
	go run ./cmd/spindle verify

docker:
	docker build -t spindle .
