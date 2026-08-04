# Maqistor Go SDK

[![CI](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/lghtr35/maqistor-go?display_name=tag&sort=semver)](https://github.com/lghtr35/maqistor-go/releases/latest)
[![License](https://img.shields.io/github/license/lghtr35/maqistor-go)](LICENSE)

The Go implementation of the [Maqistor](https://github.com/lghtr35/maqistor)
worker protocol. Use it to run mutually authenticated external workers that
receive jobs from a Maqistor server. This repository does not contain the
Maqistor server binary or a worker image, but an operator can package a Go
worker that uses this SDK and let Maqistor supervise its Docker replicas.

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

## Deploy workers

Workers are always mTLS TCP peers of Maqistor's `worker_listen` address. The
same Go worker can run in any of these modes:

- **External-only:** start the worker independently. No Docker daemon or
  `managed_config` is required.
- **Managed Docker replicas:** package the worker application in a tagged
  image, then configure Maqistor to pull, start, and reconcile the requested
  number of replicas.
- **Mixed:** independently started workers and Maqistor-managed containers may
  serve the same queue.

To use managed replicas, build and publish an image whose entrypoint constructs
and runs an SDK `Worker`. Configure the queue in Maqistor with an explicit
image tag or immutable digest—floating `latest` and `stable` tags are rejected:

```toml
[[queues]]
name = "email"
max_retries = 3
timeout_secs = 60

[queues.managed_config]
image = "ghcr.io/example/email-worker:1.2.3"
replicas = 2
env_file = "./workers/email.env"

[queues.managed_config.env_vars]
MAQISTOR_ADDR = "host.docker.internal:7829"
MAQISTOR_SERVER_NAME = "maqistor.internal"
MAQISTOR_QUEUE = "email"
```

`env_file` and `env_vars` are passed to the container; their names and how the
worker uses them are owned by the worker image, not this SDK. The managed
supervisor reconciles replicas every five seconds, restarts them with Docker's
`unless-stopped` policy, and replaces a managed container when its configured
image or environment changes.

The image must make the CA certificate, client certificate, and private key
available to its own SDK process. Maqistor currently does not inject certificate
files or Docker bind mounts for managed workers. Make the configured
`worker_listen` address routable from the container; when Maqistor is itself in
Docker, this commonly means a published port or a reachable container-network
address. See the [Maqistor deployment documentation](https://github.com/lghtr35/maqistor#deployment-topologies)
for host, container, and remote-Docker layouts.

## Reading graph

```text
Maqistor server
  <-> protocol package
  <-> sdk package
  <-> your worker handler
```

| Concern | Resource |
| --- | --- |
| Worker construction, mTLS, concurrency, draining, and Docker packaging | [sdk](sdk/README.md) |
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
