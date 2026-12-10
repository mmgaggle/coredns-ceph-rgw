BINARY       ?= coredns
GO           ?= go
CONTAINER    ?= podman
GO_IMAGE     ?= docker.io/library/golang:1.27.4
IMAGE_TAG    ?= coredns-ceph-rgw:latest

.PHONY: all build test vet tidy clean container-build container-test image

all: test build

build:
	$(GO) build -o $(BINARY) ./cmd/coredns

test:
	$(GO) test -race -v -cover ./...

vet:
	$(GO) vet ./...

tidy:
	$(GO) mod tidy

clean:
	rm -f $(BINARY) coverage.out coverage.html

container-test:
	mkdir -p .gocache .gomodcache
	$(CONTAINER) run --rm \
		-v "$(CURDIR):/work:Z" -w /work \
		-e GOCACHE=/work/.gocache \
		-e GOMODCACHE=/work/.gomodcache \
		$(GO_IMAGE) \
		go test -race -v -cover ./...

container-build:
	mkdir -p .gocache .gomodcache
	$(CONTAINER) run --rm \
		-v "$(CURDIR):/work:Z" -w /work \
		-e GOCACHE=/work/.gocache \
		-e GOMODCACHE=/work/.gomodcache \
		$(GO_IMAGE) \
		sh -c 'CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BINARY) ./cmd/coredns'

image:
	$(CONTAINER) build -t $(IMAGE_TAG) -f Containerfile .
