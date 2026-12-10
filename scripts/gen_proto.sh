#!/usr/bin/env bash
# Regenerates internal/pb from proto/raftkv.proto.
# protoc is downloaded into tools/protoc/ (gitignored); the two Go plugins are
# built with `go install` into tools/bin/ (gitignored). Versions: tools/versions.env.
# The generated code is committed, so a plain `go build` never needs this.
set -euo pipefail
cd "$(dirname "$0")/.."
source tools/versions.env
GO="${GO:-$HOME/miniconda3/envs/swecy/bin/go}"

if [ ! -x tools/protoc/bin/protoc ]; then
  mkdir -p tools/protoc
  curl -fsSL -o tools/protoc/protoc.zip "$PROTOC_URL"
  unzip -q -o tools/protoc/protoc.zip -d tools/protoc
  rm tools/protoc/protoc.zip
fi
mkdir -p tools/bin
# separate installs: the two plugins live in different modules
GOBIN="$PWD/tools/bin" "$GO" install "google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}"
GOBIN="$PWD/tools/bin" "$GO" install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@${PROTOC_GEN_GO_GRPC_VERSION}"

PATH="$PWD/tools/bin:$PATH" tools/protoc/bin/protoc \
  --proto_path=proto \
  --go_out=internal/pb --go_opt=paths=source_relative \
  --go-grpc_out=internal/pb --go-grpc_opt=paths=source_relative \
  proto/raftkv.proto
echo "generated internal/pb"
