package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

type MaqistorHTTPClient struct {
	baseURL string
	http    *http.Client
}

func NewMaqistorHTTPClient(baseURL string) *MaqistorHTTPClient {
	return NewMaqistorHTTPClientWithHTTP(baseURL, nil)
}

func NewMaqistorHTTPClientWithHTTP(baseURL string, httpClient *http.Client) *MaqistorHTTPClient {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &MaqistorHTTPClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    httpClient,
	}
}

func (c *MaqistorHTTPClient) url(path string) string {
	return c.baseURL + path
}

func (c *MaqistorHTTPClient) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("/health"), nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return apiErrorFromResponse(resp)
}

func (c *MaqistorHTTPClient) Enqueue(ctx context.Context, request JobRequest) (JobResponse, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return JobResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url("/jobs"), bytes.NewReader(body))
	if err != nil {
		return JobResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return JobResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		return JobResponse{}, apiErrorFromResponse(resp)
	}
	return decodeJobResponse(resp.Body)
}

func (c *MaqistorHTTPClient) GetJob(ctx context.Context, id int64) (JobResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url(fmt.Sprintf("/jobs/%d", id)), nil)
	if err != nil {
		return JobResponse{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return JobResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return JobResponse{}, apiErrorFromResponse(resp)
	}
	return decodeJobResponse(resp.Body)
}

func decodeJobResponse(r io.Reader) (JobResponse, error) {
	var job JobResponse
	if err := json.NewDecoder(r).Decode(&job); err != nil {
		return JobResponse{}, err
	}
	return job, nil
}

func apiErrorFromResponse(resp *http.Response) error {
	data, readErr := io.ReadAll(resp.Body)
	if readErr != nil && len(data) == 0 {
		return &APIError{Status: resp.StatusCode, Message: readErr.Error()}
	}
	var body ErrorBody
	if err := json.Unmarshal(data, &body); err == nil && body.Error != "" {
		return &APIError{Status: resp.StatusCode, Message: body.Error}
	}
	msg := resp.Status
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	return &APIError{Status: resp.StatusCode, Message: msg}
}

var _ MaqistorClient = (*MaqistorHTTPClient)(nil)
