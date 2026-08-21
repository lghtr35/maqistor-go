# Maqistor Go client SDK

Thin Go client for submitting and querying Maqistor jobs. This package speaks
HTTP only today via `MaqistorHTTPClient`, which implements `MaqistorClient`
(`Health`, `Enqueue`, `GetJob`). Other transports can implement the same
interface later without changing call sites that depend on `MaqistorClient`.

## Install

```sh
go get github.com/lghtr35/maqistor-go/client/sdk@latest
```

Both this package and `worker/sdk` are named `sdk`. Use an import alias when a
file imports both:

```go
import (
	clientsdk "github.com/lghtr35/maqistor-go/client/sdk"
	workersdk "github.com/lghtr35/maqistor-go/worker/sdk"
)
```

## Example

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

`Enqueue` maps to `POST /jobs` (`201` + `{ id, name, status }`).
`GetJob` maps to `GET /jobs/{id}`. API failures become `*APIError` with the
status and the server `error` message.

The HTTP surface returns only job identity and status. A connected worker is
still required for execution.

## Related documentation

- [Maqistor Go SDK](../../README.md) - repository overview and package map.
- [worker/sdk](../../worker/sdk/README.md) - external worker runtime.
- [worker/protocol](../../worker/protocol/README.md) - worker wire protocol.
- [Maqistor HTTP API](https://github.com/lghtr35/maqistor/blob/main/crates/api/README.md) - routes and status codes.
