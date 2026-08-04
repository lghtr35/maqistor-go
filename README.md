# Maqistor Go SDK

[![CI](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/lghtr35/maqistor-go?display_name=tag&sort=semver)](https://github.com/lghtr35/maqistor-go/releases/latest)
[![License](https://img.shields.io/github/license/lghtr35/maqistor-go)](LICENSE)

The Go implementation of the [Maqistor](https://github.com/lghtr35/maqistor)
worker protocol. Use it to run mutually authenticated external workers that
receive jobs from a Maqistor server; this repository does not contain the
Maqistor server binary or a container image.

## Install

Install a released version of the SDK:

```sh
go get github.com/lghtr35/maqistor-go/sdk@v0.1.0
```

The `sdk` and `protocol` packages are released together from this root Go
module. Release tags (`vX.Y.Z`) are the publication mechanism used by Go
tooling, so no separate package registry is required.

## Run a worker

Provide a client certificate and key signed by the CA trusted by the
Maqistor server. `ServerName` must match the server certificate, and
`MaqistorAddr` must be reachable from the worker.

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"

	"github.com/lghtr35/maqistor-go/sdk"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	worker := sdk.NewWorker(
		sdk.WorkerConnection{
			MaqistorAddr:   "127.0.0.1:7829",
			ServerName:     "maqistor.internal",
			CaCertPath:     "certs/ca.pem",
			ClientCertPath: "certs/worker-cert.pem",
			ClientKeyPath:  "certs/worker-key.pem",
		},
		"email",
		16,
		func(job sdk.Job[json.RawMessage]) ([]byte, error) {
			// Process job.Payload and return the result bytes.
			return []byte("ok"), nil
		},
	)

	if err := worker.RunWithContext(ctx); err != nil {
		log.Fatal(err)
	}
}
```

Cancelling the context asks Maqistor to drain the worker: the worker finishes
jobs already accepted, reports their results, and closes the session. Supervise
and restart the worker if `Run` or `RunWithContext` returns a connection, TLS,
protocol, or remote error.

## Reading graph

```text
Maqistor server
  <-> protocol package
  <-> sdk package
  <-> your worker handler
```

| Concern | Resource |
| --- | --- |
| Worker construction, mTLS, concurrency, and draining | [sdk](sdk/README.md) |
| CBOR frames and worker message types | [protocol](protocol/README.md) |
| Server configuration and the language-neutral contract | [Maqistor](https://github.com/lghtr35/maqistor) |

## Development

```sh
go vet ./...
go test ./...
go mod verify
go mod tidy -diff
```

The CI workflow runs these checks for pull requests and updates to `main`.
Pushing a `v*` tag runs the same checks and creates a GitHub Release. After
releasing, verify distribution with
`go get github.com/lghtr35/maqistor-go/sdk@vX.Y.Z`.
