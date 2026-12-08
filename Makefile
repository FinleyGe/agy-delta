BINARY := plugin/bin/agy-delta
GOCACHE ?= /tmp/go-build

.PHONY: all build build-ui test vet validate install-cli install-plugin clean

all: build

build: build-ui
	mkdir -p plugin/bin
	GOCACHE=$(GOCACHE) go build -trimpath -ldflags="-s -w" -o $(BINARY) ./cmd/agy-delta

build-ui:
	cd web/mcp-app && bun run build

test:
	GOCACHE=$(GOCACHE) go test -race -count=1 ./...

vet:
	GOCACHE=$(GOCACHE) go vet ./...

validate: build
	agy plugin validate plugin/ --strict

install-cli: build
	mkdir -p $(HOME)/.local/bin
	cp $(BINARY) $(HOME)/.local/bin/agy-delta.tmp
	chmod +x $(HOME)/.local/bin/agy-delta.tmp
	mv -f $(HOME)/.local/bin/agy-delta.tmp $(HOME)/.local/bin/agy-delta

install-plugin: build
	mkdir -p $(HOME)/.gemini/config/plugins
	rm -rf $(HOME)/.gemini/config/plugins/delta
	cp -R plugin $(HOME)/.gemini/config/plugins/delta

clean:
	rm -f $(BINARY)
