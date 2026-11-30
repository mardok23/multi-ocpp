IMAGE ?= ghcr.io/mardok23/multi-ocpp
VERSION ?= latest
PLATFORM ?= linux/amd64,linux/arm64
TARGET_ARCH := $(shell uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/; s/arm64/arm64/')
TARGET_PLATFORM ?= linux/$(TARGET_ARCH)
BUILDER ?= multi-ocpp-builder

.PHONY: test build run push manifest clean builder

test:
	go test ./...

build:
	docker build --platform $(TARGET_PLATFORM) -t $(IMAGE):$(VERSION) .

builder:
	docker buildx create --name $(BUILDER) --use 2>/dev/null || docker buildx use $(BUILDER)
	docker buildx inspect --bootstrap

push: builder test
	docker buildx build \
		--platform $(PLATFORM) \
		--tag $(IMAGE):$(VERSION) \
		--push \
		.

manifest: push
	docker buildx imagetools inspect $(IMAGE):$(VERSION)

run:
	docker run --rm \
		-p 8887:8887 \
		-v "$(CURDIR)/config.json:/app/config/config.json:ro" \
		$(IMAGE):$(VERSION)

clean:
	docker buildx rm $(BUILDER) 2>/dev/null || true
