GO ?= go
BIN_DIR ?= bin

.PHONY: all build build-server build-cli run-server run-cli

all: build

build: build-server build-cli

build-server: | $(BIN_DIR)
	$(GO) build -o "$(BIN_DIR)/bedrock" ./cmd/bedrock

build-cli: | $(BIN_DIR)
	$(GO) build -o "$(BIN_DIR)/bedrockctl" ./cmd/bedrockctl

run-server: build-server
	"$(BIN_DIR)/bedrock"

run-cli: build-cli
	"$(BIN_DIR)/bedrockctl" $(ARGS)

$(BIN_DIR):
	mkdir -p "$@"
