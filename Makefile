BINARY := failoverd

.PHONY: build test vet fmt run clean

build:
	go build -trimpath -o $(BINARY) ./cmd/failoverd

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

run: build
	./$(BINARY) -config config.yaml

clean:
	rm -f $(BINARY)
