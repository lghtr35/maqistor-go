# Maqistor Go worker SDK

The `sdk` package runs an external Maqistor worker over mutual TLS. A worker
registers its queue and capacity, handles dispatched jobs, sends heartbeats and
results, and participates in graceful server-coordinated draining.

## Install

```sh
go get github.com/lghtr35/maqistor-go/sdk@v0.1.0
```

## Configure and run

Create a `WorkerConnection` using the Maqistor worker listener address, the
DNS name presented by its server certificate, and PEM files for the trusted CA
and worker client identity. `NewWorker` accepts a queue name, a positive
concurrency limit, and a handler for decoded job payloads.

```go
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
	func(job sdk.Job[MyPayload]) ([]byte, error) {
		return handle(job.Payload)
	},
)
err := worker.Run()
```

Payloads are JSON-decoded into `Job[T].Payload`; a handler returns the result
bytes sent to Maqistor or an error reported as a failed job result.

## Lifecycle and shutdown

`Run` owns one worker session and returns on connection, TLS, protocol, or
remote errors. Callers that need persistent operation should supervise and
restart it.

Use `RunWithContext` to drain on a process lifecycle signal. After the context
is cancelled, the worker asks the server to drain, completes every accepted
job, reports their results, then closes the session. The server must configure
the queue and trust the worker client certificate.

```go
ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
defer cancel()
err := worker.RunWithContext(ctx)
```

## Related documentation

- [Maqistor Go SDK](../README.md) - installation and a complete worker example.
- [protocol](../protocol/README.md) - interoperable framing and message types.
- [Maqistor server](https://github.com/lghtr35/maqistor) - queue and worker TLS configuration.
