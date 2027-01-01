BINARY := bin/vllm-queue-scaler
VERSION ?= 0.1.0
LDFLAGS := -s -w -X main.Version=$(VERSION)

.PHONY: build test vet demo clean

build:
	@mkdir -p bin
	go build -trimpath -ldflags="$(LDFLAGS)" -o $(BINARY) ./cmd/vllm-queue-scaler

test:
	go test -race -cover ./...

vet:
	go vet ./...

demo: build
	./$(BINARY) --demo

clean:
	rm -rf bin
