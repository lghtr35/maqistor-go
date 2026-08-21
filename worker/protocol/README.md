# Maqistor Go worker protocol

The `protocol` package implements the language-neutral worker wire contract
used by Maqistor. It encodes and decodes versioned, length-prefixed CBOR frames
for worker registration, job dispatches and results, heartbeats, draining, and
remote errors.

## Use

Most workers should use [the worker `sdk` package](../sdk/README.md), which
manages mutual TLS, session lifecycle, concurrency, heartbeats, and graceful
draining. Use `protocol` directly only when implementing another worker runtime
or testing protocol compatibility.

```sh
go get github.com/lghtr35/maqistor-go/worker/protocol@latest
```

`WireFrame` carries one `WorkerMessage` and uses protocol version 1.
`WriteFrame` and `ReadFrame` encode and decode the four-byte big-endian frame
length followed by its CBOR body. Frames larger than one MiB are rejected.

The package test fixtures verify byte-level compatibility with Maqistor's Rust
implementation, including byte-string payload encoding and the success/error
shape of job results.

## Related documentation

- [Maqistor Go SDK](../../README.md) - worker installation and lifecycle.
- [worker/sdk](../sdk/README.md) - the preferred external-worker runtime.
- [client/sdk](../../client/sdk/README.md) - application client SDK.
- [Maqistor server](https://github.com/lghtr35/maqistor) - protocol and server configuration context.
