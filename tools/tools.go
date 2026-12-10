//go:build tools

// Package tools pins the module dependencies the project uses so that
// `go mod tidy` keeps them before the real code imports them.
package tools

import (
	_ "github.com/anishathalye/porcupine"
	_ "google.golang.org/grpc"
	_ "google.golang.org/protobuf/proto"
)
