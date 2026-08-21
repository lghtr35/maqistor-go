# Maqistor Go SDK

[![CI](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lghtr35/maqistor-go/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/lghtr35/maqistor-go?display_name=tag&sort=semver)](https://github.com/lghtr35/maqistor-go/releases/latest)
[![License](https://img.shields.io/github/license/lghtr35/maqistor-go)](LICENSE)

Go packages for [Maqistor](https://github.com/lghtr35/maqistor): a worker
protocol and runtime for mutually authenticated external workers, plus a
client SDK for application code. This repository does not contain the Maqistor
server binary or a worker image, but an operator can package a Go worker that
uses `worker/sdk` and let Maqistor supervise its Docker replicas.

## Install

Install a released version of the packages you need:

```sh
go get github.com/lghtr35/maqistor-go/worker/sdk@latest
go get github.com/lghtr35/maqistor-go/worker/protocol@latest
go get github.com/lghtr35/maqistor-go/client/sdk@latest
```

All packages are released together from this root Go module. Release tags
(`vX.Y.Z`) are the publication mechanism used by Go tooling, so no separate
package registry is required.

`worker/sdk` and `client/sdk` both use `package sdk`. Import with aliases when
a file needs both.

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

	"github.com/lghtr35/maqistor-go/worker/sdk"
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

## Submit jobs

Use `client/sdk` against Maqistor's HTTP API. The response is only job identity
and status; a connected worker is still required for execution.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/lghtr35/maqistor-go/client/sdk"
)

func main() {
	client := sdk.NewMaqistorHTTPClient("http://127.0.0.1:7828")
	ctx := context.Background()

	if err := client.Health(ctx); err != nil {
		log.Fatal(err)
	}

	job, err := client.Enqueue(ctx, sdk.JobRequest{
		Name:    "example",
		Payload: map[string]any{"message": "hello"},
	})
	if err != nil {
		log.Fatal(err)
	}

	same, err := client.GetJob(ctx, job.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(same.ID, same.Name, same.Status)
}
```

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
  <-> worker/protocol package
  <-> worker/sdk package
  <-> your worker handler

Application code
  <-> client/sdk package
  <-> Maqistor server
```

| Concern | Resource |
| --- | --- |
| Worker construction, mTLS, concurrency, draining, and Docker packaging | [worker/sdk](worker/sdk/README.md) |
| CBOR frames and worker message types | [worker/protocol](worker/protocol/README.md) |
| Application client (enqueue / query jobs) | [client/sdk](client/sdk/README.md) |
| Server configuration and the language-neutral contract | [Maqistor](https://github.com/lghtr35/maqistor) |

## Breaking change note

`v0.1.x` used import paths `.../sdk` and `.../protocol`. Those paths are
removed. Update imports to `.../worker/sdk` and `.../worker/protocol`.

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
`go get github.com/lghtr35/maqistor-go/worker/sdk@vX.Y.Z`.
