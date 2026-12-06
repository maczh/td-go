// A separate module on purpose: the benchmarks below link the official CGO driver, and the root
// module's gate (`make no-cgo`) has to keep failing if any cgo appears in its dependency graph.
// Nesting a module here keeps `./...` at the root cgo-free by construction rather than by a build
// tag somebody can forget to set.
module github.com/maczh/td-go/v3/bench

go 1.22

require (
	github.com/maczh/td-go/v3 v0.0.0
	github.com/taosdata/driver-go/v3 v3.9.0
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180228061459-e0a39a4cb421 // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
)

replace github.com/maczh/td-go/v3 => ../

// To measure the checkout the driver was written against rather than the tag, uncomment:
// replace github.com/taosdata/driver-go/v3 => /home/macro/Work/go/src/github.com/taosdata/driver-go
