package sdk

type JobRequest struct {
	Name    string `json:"name"`
	Payload any    `json:"payload"`
}

type JobResponse struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

type ErrorBody struct {
	Error string `json:"error"`
}
