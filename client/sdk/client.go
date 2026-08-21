package sdk

import (
	"context"
	"fmt"
)

type MaqistorClient interface {
	Health(ctx context.Context) error
	Enqueue(ctx context.Context, request JobRequest) (JobResponse, error)
	GetJob(ctx context.Context, id int64) (JobResponse, error)
}

// APIError is a non-success HTTP response from Maqistor.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("maqistor http %d: %s", e.Status, e.Message)
}
