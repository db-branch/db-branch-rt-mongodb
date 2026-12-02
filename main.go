// Command db-branch-rt-mongodb is a runtime module that lets db-branch branch
// MongoDB Community Server (docs/runtime-modules-standard.md). It serves the
// Runtime gRPC service as db-branch-rt-mongodb and has the core run `mongod`
// in a db-branch-rt@ unit.
package main

import (
	"github.com/db-branch/db-branch/pkg/ext/runtimeplugin"
)

func main() { runtimeplugin.Serve(newModule()) }
