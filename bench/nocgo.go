//go:build !cgo

package main

import (
	"context"
	"errors"
)

// This half exists so that `CGO_ENABLED=0 go vet ./...` and a build of the bench work on a machine that
// cannot link libtaos, without the workload list having to know about it. The routes report themselves
// unavailable rather than being silently dropped from the table.

func libtaosPresent() bool { return false }

var errNoCgo = errors.New("bench: this binary was built with CGO_ENABLED=0, so the CGO routes cannot run")

func cgoStmt2(context.Context, config) (writeFunc, func(), error)   { return nil, nil, errNoCgo }
func cgoSQLText(context.Context, config) (writeFunc, func(), error) { return nil, nil, errNoCgo }
