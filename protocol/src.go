package protocol

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
)

const ProtocolVersion = 1
const MaxFrameBytes = 1024 * 1024 // 1MB
const HeartbeatInterval = 5 * time.Second
const JobResultStatusSuccess = "succeeded"
const JobResultStatusError = "failed"

type JobResult struct {
	Status  string `cbor:"status"`
	Payload []byte `cbor:"payload"`
	Message string `cbor:"message"`
}

// MarshalCBOR writes the exact tagged-union representation used by Maqistor.
func (r JobResult) MarshalCBOR() ([]byte, error) {
	switch r.Status {
	case JobResultStatusSuccess:
		return cbor.Marshal(struct {
			Status  string `cbor:"status"`
			Payload []byte `cbor:"payload"`
		}{
			Status:  r.Status,
			Payload: r.Payload,
		})
	case JobResultStatusError:
		return cbor.Marshal(struct {
			Status  string `cbor:"status"`
			Message string `cbor:"message"`
		}{
			Status:  r.Status,
			Message: r.Message,
		})
	default:
		return nil, fmt.Errorf("marshal job result: %w", ErrMalformed)
	}
}

func (r *JobResult) UnmarshalCBOR(data []byte) error {
	var head struct {
		Status string `cbor:"status"`
	}
	if err := cbor.Unmarshal(data, &head); err != nil {
		return err
	}

	switch head.Status {
	case JobResultStatusSuccess:
		var value struct {
			Status  string `cbor:"status"`
			Payload []byte `cbor:"payload"`
		}
		if err := cbor.Unmarshal(data, &value); err != nil {
			return err
		}
		r.Status = value.Status
		r.Payload = value.Payload
		r.Message = ""
		return nil
	case JobResultStatusError:
		var value struct {
			Status  string `cbor:"status"`
			Message string `cbor:"message"`
		}
		if err := cbor.Unmarshal(data, &value); err != nil {
			return err
		}
		r.Status = value.Status
		r.Payload = nil
		r.Message = value.Message
		return nil
	default:
		return ErrMalformed
	}
}

func NewSuccessJobResult(payload []byte) JobResult {
	return JobResult{
		Status:  JobResultStatusSuccess,
		Payload: payload,
		Message: "",
	}
}

func NewErrorJobResult(message string) JobResult {
	return JobResult{
		Status:  JobResultStatusError,
		Payload: nil,
		Message: message,
	}
}

type WorkerMessage interface {
	Type() string
}

type baseWorkerMessage struct {
	Type string `cbor:"type"`
}

type frame struct {
	ProtocolVersion uint16          `cbor:"protocol_version"`
	Payload         cbor.RawMessage `cbor:"payload"`
}

type WireFrame struct {
	ProtocolVersion uint16        `cbor:"protocol_version"`
	Payload         WorkerMessage `cbor:"payload"`
}

func NewWireFrame(payload WorkerMessage) WireFrame {
	return WireFrame{
		ProtocolVersion: ProtocolVersion,
		Payload:         payload,
	}
}

func DecodeWireFrame(data []byte) (WireFrame, error) {
	var f frame
	if err := cbor.Unmarshal(data, &f); err != nil {
		return WireFrame{}, fmt.Errorf("decode frame: %w", err)
	}

	if f.ProtocolVersion != ProtocolVersion {
		return WireFrame{}, ErrUnsupportedVersion
	}

	var head baseWorkerMessage
	if err := cbor.Unmarshal(f.Payload, &head); err != nil {
		return WireFrame{}, fmt.Errorf("decode frame: %w", err)
	}

	var msg WorkerMessage
	switch head.Type {
	case "register":
		var m RegisterMessage
		if err := cbor.Unmarshal(f.Payload, &m); err != nil {
			return WireFrame{}, fmt.Errorf("decode frame: %w", err)
		}
		msg = m
	case "job_dispatch":
		var m JobDispatchMessage
		if err := cbor.Unmarshal(f.Payload, &m); err != nil {
			return WireFrame{}, fmt.Errorf("decode frame: %w", err)
		}
		msg = m
	case "job_result":
		var m JobResultMessage
		if err := cbor.Unmarshal(f.Payload, &m); err != nil {
			return WireFrame{}, fmt.Errorf("decode frame: %w", err)
		}
		msg = m
	case "heartbeat":
		msg = NewHeartbeatMessage()
	case "drain":
		msg = NewDrainMessage()
	case "draining":
		msg = NewDrainingMessage()
	case "registered":
		var m RegisteredMessage
		if err := cbor.Unmarshal(f.Payload, &m); err != nil {
			return WireFrame{}, fmt.Errorf("decode frame: %w", err)
		}
		msg = m
	case "error":
		var m ErrorMessage
		if err := cbor.Unmarshal(f.Payload, &m); err != nil {
			return WireFrame{}, fmt.Errorf("decode frame: %w", err)
		}
		msg = m
	default:
		return WireFrame{}, ErrMalformed
	}
	return WireFrame{ProtocolVersion: f.ProtocolVersion, Payload: msg}, nil
}

func (f WireFrame) Encode() ([]byte, error) {
	if f.ProtocolVersion != ProtocolVersion {
		return nil, ErrUnsupportedVersion
	}
	type wire struct {
		ProtocolVersion uint16 `cbor:"protocol_version"`
		Payload         any    `cbor:"payload"`
	}
	return cbor.Marshal(wire{
		ProtocolVersion: f.ProtocolVersion,
		Payload:         f.Payload,
	})
}

type RegisterMessage struct {
	baseWorkerMessage
	InstanceId  uuid.UUID `cbor:"instance_id"`
	QueueName   string    `cbor:"queue_name"`
	RunningJobs uint32    `cbor:"running_jobs"`
	FreeSlots   uint32    `cbor:"free_slots"`
}

func (m RegisterMessage) Type() string {
	return "register"
}

func NewRegisterMessage(instanceId uuid.UUID, queueName string, runningJobs uint32, freeSlots uint32) RegisterMessage {
	return RegisterMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "register"},
		InstanceId:        instanceId,
		QueueName:         queueName,
		RunningJobs:       runningJobs,
		FreeSlots:         freeSlots,
	}
}

type JobDispatchMessage struct {
	baseWorkerMessage
	JobId          int64  `cbor:"job_id"`
	DispatchId     string `cbor:"dispatch_id"`
	ExecutionCount uint32 `cbor:"execution_count"`
	Payload        []byte `cbor:"payload"`
}

func (m JobDispatchMessage) MarshalCBOR() ([]byte, error) {
	return cbor.Marshal(struct {
		Type           string `cbor:"type"`
		JobId          int64  `cbor:"job_id"`
		DispatchId     string `cbor:"dispatch_id"`
		ExecutionCount uint32 `cbor:"execution_count"`
		Payload        []byte `cbor:"payload"`
	}{
		Type:           m.Type(),
		JobId:          m.JobId,
		DispatchId:     m.DispatchId,
		ExecutionCount: m.ExecutionCount,
		Payload:        m.Payload,
	})
}

func (m JobDispatchMessage) Type() string {
	return "job_dispatch"
}

func NewJobDispatchMessage(jobId int64, dispatchId string, executionCount uint32, payload []byte) JobDispatchMessage {
	return JobDispatchMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "job_dispatch"},
		JobId:             jobId,
		DispatchId:        dispatchId,
		ExecutionCount:    executionCount,
		Payload:           payload,
	}
}

type JobResultMessage struct {
	baseWorkerMessage
	JobId       int64     `cbor:"job_id"`
	DispatchId  string    `cbor:"dispatch_id"`
	Result      JobResult `cbor:"result"`
	RunningJobs uint32    `cbor:"running_jobs"`
	FreeSlots   uint32    `cbor:"free_slots"`
}

func (m JobResultMessage) Type() string {
	return "job_result"
}

func NewJobResultMessage(jobId int64, dispatchId string, result JobResult, runningJobs uint32, freeSlots uint32) JobResultMessage {
	return JobResultMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "job_result"},
		JobId:             jobId,
		DispatchId:        dispatchId,
		Result:            result,
		RunningJobs:       runningJobs,
		FreeSlots:         freeSlots,
	}
}

type HeartbeatMessage struct {
	baseWorkerMessage
}

type DrainMessage struct {
	baseWorkerMessage
}

func (m DrainMessage) Type() string {
	return "drain"
}

func NewDrainMessage() DrainMessage {
	return DrainMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "drain"},
	}
}

type DrainingMessage struct {
	baseWorkerMessage
}

func (m DrainingMessage) Type() string {
	return "draining"
}

func NewDrainingMessage() DrainingMessage {
	return DrainingMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "draining"},
	}
}

func (m HeartbeatMessage) Type() string {
	return "heartbeat"
}

func NewHeartbeatMessage() HeartbeatMessage {
	return HeartbeatMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "heartbeat"},
	}
}

type RegisteredMessage struct {
	baseWorkerMessage
	QueueName string `cbor:"queue_name"`
}

func (m RegisteredMessage) Type() string {
	return "registered"
}

func NewRegisteredMessage(queueName string) RegisteredMessage {
	return RegisteredMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "registered"},
		QueueName:         queueName,
	}
}

type ErrorMessage struct {
	baseWorkerMessage
	Code    string `cbor:"code"`
	Message string `cbor:"message"`
}

func (m ErrorMessage) Type() string {
	return "error"
}

func NewErrorMessage(code string, message string) ErrorMessage {
	return ErrorMessage{
		baseWorkerMessage: baseWorkerMessage{Type: "error"},
		Code:              code,
		Message:           message,
	}
}

type ProtocolError struct {
	Code    string `cbor:"code"`
	Message string `cbor:"message"`
}

const (
	ErrorCodeUnsupportedVersion = "unsupported_version"
	ErrorCodeFrameTooLarge      = "frame_too_large"
	ErrorCodeMalformed          = "malformed"
	ErrorCodeIo                 = "io"
)

var (
	ErrUnsupportedVersion = ProtocolError{Code: ErrorCodeUnsupportedVersion, Message: "unsupported protocol version"}
	ErrFrameTooLarge      = ProtocolError{Code: ErrorCodeFrameTooLarge, Message: "frame exceeds 1MB limit"}
	ErrMalformed          = ProtocolError{Code: ErrorCodeMalformed, Message: "malformed frame"}
	ErrIo                 = ProtocolError{Code: ErrorCodeIo, Message: "I/O error"}
)

func (e ProtocolError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func WriteFrame(writer *bufio.Writer, frame WireFrame) error {
	body, err := frame.Encode()
	if err != nil {
		return err
	}
	if len(body) > MaxFrameBytes {
		return ErrFrameTooLarge
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(body)))
	if _, err := writer.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := writer.Write(body); err != nil {
		return err
	}
	return writer.Flush()
}

func ReadFrame(reader *bufio.Reader) (WireFrame, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(reader, lenBuf[:]); err != nil {
		return WireFrame{}, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n > MaxFrameBytes {
		return WireFrame{}, ErrFrameTooLarge
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(reader, body); err != nil {
		return WireFrame{}, err
	}
	return DecodeWireFrame(body)
}
