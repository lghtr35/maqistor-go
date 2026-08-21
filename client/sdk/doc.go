// Package sdk is a thin client for submitting and querying Maqistor jobs over
// HTTP. Shared request and response shapes live in this package; the only
// transport today is MaqistorHTTPClient, which implements MaqistorClient (Health,
// Enqueue, GetJob).
package sdk
