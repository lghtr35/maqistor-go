package sdk

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lghtr35/maqistor-go/worker/protocol"
)

var (
	ErrUnexpectedQueue    = errors.New("unexpected queue")
	ErrParseCA            = errors.New("could not parse CA")
	ErrInvalidConcurrency = errors.New("worker concurrency must be greater than zero")
	ErrNilHandler         = errors.New("worker handler must not be nil")
	ErrNilContext         = errors.New("worker shutdown context must not be nil")
	ErrStopped            = errors.New("worker stopped")
)

type Job[T any] struct {
	Id             int64  `json:"id"`
	DispatchId     string `json:"dispatch_id"`
	ExecutionCount uint32 `json:"execution_count"`
	Payload        T      `json:"payload"`
}

type WorkerConnection struct {
	MaqistorAddr   string
	ServerName     string
	CaCertPath     string
	ClientCertPath string
	ClientKeyPath  string
}

type Handler[T any] func(Job[T]) ([]byte, error)

type Worker[T any] struct {
	Connection  WorkerConnection
	QueueName   string
	Concurrency uint32
	Handler     Handler[T]
}

func NewWorker[T any](connection WorkerConnection, queueName string, concurrency uint32, handler Handler[T]) *Worker[T] {
	return &Worker[T]{
		Connection:  connection,
		QueueName:   queueName,
		Concurrency: concurrency,
		Handler:     handler,
	}
}

// Run opens a worker session that runs until the session fails.  It mirrors
// Maqistor's Rust Worker::run.
func (w *Worker[T]) Run() error {
	return w.RunWithContext(context.Background())
}

// RunWithContext opens a worker session that drains gracefully when ctx is
// cancelled.  The caller owns signal handling and any process-level grace
// deadline, mirroring Maqistor's Rust Worker::run_until.
func (w *Worker[T]) RunWithContext(ctx context.Context) error {
	if err := w.validate(ctx); err != nil {
		return err
	}

	conn, err := w.dialMTLS(ctx)
	if err != nil {
		return err
	}
	return w.runWithConn(conn, ctx)
}

func (w *Worker[T]) validate(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if w.Concurrency == 0 {
		return ErrInvalidConcurrency
	}
	if w.Handler == nil {
		return ErrNilHandler
	}
	return nil
}

func (w *Worker[T]) runWithConn(conn io.ReadWriteCloser, shutdown context.Context) error {
	defer func() { _ = conn.Close() }()

	writer := bufio.NewWriter(conn)
	reader := bufio.NewReader(conn)
	if err := protocol.WriteFrame(writer, protocol.NewWireFrame(protocol.NewRegisterMessage(
		uuid.New(),
		w.QueueName,
		0,
		w.Concurrency,
	))); err != nil {
		return err
	}

	done := make(chan struct{})
	outbound := make(chan outboundFrame, int(w.Concurrency)+1)
	inbound := make(chan protocol.WireFrame, 1)
	readErr := make(chan error, 1)
	writeErr := make(chan error, 1)
	writerDone := make(chan error, 1)
	heartbeatsDone := make(chan struct{})
	slots := make(chan struct{}, w.Concurrency)

	go readLoop(reader, inbound, readErr, done)
	go writeLoop(writer, outbound, done, writeErr, writerDone)
	go heartbeatLoop(done, outbound, heartbeatsDone)

	err := w.serve(shutdown, done, inbound, readErr, writeErr, outbound, slots)
	close(done)
	<-heartbeatsDone

	if err != nil {
		return err
	}

	// A clean drain has waited for all accepted job results to be written, so
	// no goroutine can send another frame after this point.
	close(outbound)
	return <-writerDone
}

func (w *Worker[T]) dialMTLS(ctx context.Context) (io.ReadWriteCloser, error) {
	cert, err := tls.LoadX509KeyPair(w.Connection.ClientCertPath, w.Connection.ClientKeyPath)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(w.Connection.CaCertPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, ErrParseCA
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      roots,
		ServerName:   w.Connection.ServerName,
		MinVersion:   tls.VersionTLS12,
	}
	return (&tls.Dialer{Config: cfg}).DialContext(ctx, "tcp", w.Connection.MaqistorAddr)
}

type outboundFrame struct {
	message protocol.WorkerMessage
	written chan<- error
}

type sessionState uint8

const (
	sessionServing sessionState = iota
	sessionAwaitingDrain
	sessionDraining
)

func (w *Worker[T]) serve(
	shutdown context.Context,
	done <-chan struct{},
	inbound <-chan protocol.WireFrame,
	readErr <-chan error,
	writeErr <-chan error,
	outbound chan<- outboundFrame,
	slots chan struct{},
) error {
	var jobs sync.WaitGroup
	jobErr := make(chan error, 1)
	state := sessionServing
	var jobsDone <-chan struct{}

	for {
		shutdownDone := shutdown.Done()
		if state != sessionServing {
			shutdownDone = nil
		}

		select {
		case <-shutdownDone:
			if err := sendAndWait(done, outbound, protocol.NewDrainMessage()); err != nil {
				return err
			}
			state = sessionAwaitingDrain
		case frame := <-inbound:
			switch message := frame.Payload.(type) {
			case protocol.RegisteredMessage:
				if message.QueueName != w.QueueName {
					return ErrUnexpectedQueue
				}
			case protocol.JobDispatchMessage:
				if state == sessionDraining {
					return protocol.ErrMalformed
				}
				select {
				case slots <- struct{}{}:
					jobs.Add(1)
					go w.executeJob(done, &jobs, jobErr, outbound, slots, message)
				default:
					runningJobs, freeSlots := capacitySnapshot(w.Concurrency, slots)
					if err := sendAndWait(done, outbound, protocol.NewJobResultMessage(
						message.JobId,
						message.DispatchId,
						protocol.NewErrorJobResult("worker at capacity"),
						runningJobs,
						freeSlots,
					)); err != nil {
						return err
					}
				}
			case protocol.DrainingMessage:
				if state != sessionAwaitingDrain {
					return protocol.ErrMalformed
				}
				state = sessionDraining
				finished := make(chan struct{})
				jobsDone = finished
				go func() {
					jobs.Wait()
					close(finished)
				}()
			case protocol.HeartbeatMessage:
				// The server does not currently emit heartbeats, but they are valid.
			case protocol.ErrorMessage:
				return fmt.Errorf("%s: %s", message.Code, message.Message)
			default:
				return protocol.ErrMalformed
			}
		case err := <-readErr:
			return err
		case err := <-writeErr:
			return err
		case err := <-jobErr:
			return err
		case <-jobsDone:
			return nil
		}
	}
}

func readLoop(reader *bufio.Reader, inbound chan<- protocol.WireFrame, readErr chan<- error, done <-chan struct{}) {
	for {
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			select {
			case readErr <- err:
			case <-done:
			}
			return
		}
		select {
		case inbound <- frame:
		case <-done:
			return
		}
	}
}

func writeLoop(writer *bufio.Writer, outbound <-chan outboundFrame, done <-chan struct{}, writeErr chan<- error, writerDone chan<- error) {
	for {
		select {
		case <-done:
			writerDone <- nil
			return
		case frame, ok := <-outbound:
			if !ok {
				writerDone <- nil
				return
			}
			err := protocol.WriteFrame(writer, protocol.NewWireFrame(frame.message))
			if frame.written != nil {
				frame.written <- err
			}
			if err != nil {
				select {
				case writeErr <- err:
				default:
				}
				writerDone <- err
				return
			}
		}
	}
}

func heartbeatLoop(done <-chan struct{}, outbound chan<- outboundFrame, heartbeatsDone chan<- struct{}) {
	defer close(heartbeatsDone)
	ticker := time.NewTicker(protocol.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			select {
			case outbound <- outboundFrame{message: protocol.NewHeartbeatMessage()}:
			case <-done:
				return
			default:
				// Heartbeats are advisory.  Job results and drain frames wait for
				// writer capacity and therefore cannot be dropped.
			}
		}
	}
}

func sendAndWait(done <-chan struct{}, outbound chan<- outboundFrame, message protocol.WorkerMessage) error {
	written := make(chan error, 1)
	select {
	case outbound <- outboundFrame{message: message, written: written}:
	case <-done:
		return ErrStopped
	}

	select {
	case err := <-written:
		return err
	case <-done:
		return ErrStopped
	}
}

func (w *Worker[T]) executeJob(
	done <-chan struct{},
	jobs *sync.WaitGroup,
	jobErr chan<- error,
	outbound chan<- outboundFrame,
	slots chan struct{},
	m protocol.JobDispatchMessage,
) {
	defer jobs.Done()
	released := false
	release := func() {
		if released {
			return
		}
		<-slots
		released = true
	}
	defer release()

	var payload T
	if err := json.Unmarshal(m.Payload, &payload); err != nil {
		release()
		runningJobs, freeSlots := capacitySnapshot(w.Concurrency, slots)
		w.reportJobError(done, jobErr, outbound, protocol.NewJobResultMessage(
			m.JobId,
			m.DispatchId,
			protocol.NewErrorJobResult(fmt.Sprintf("invalid job payload: %v", err)),
			runningJobs,
			freeSlots,
		))
		return
	}

	var result []byte
	var err error
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				result = nil
				err = fmt.Errorf("handler panic: %v", rec)
			}
		}()
		result, err = w.Handler(Job[T]{
			Id:             m.JobId,
			DispatchId:     m.DispatchId,
			ExecutionCount: m.ExecutionCount,
			Payload:        payload,
		})
	}()

	release()

	jobResult := protocol.NewSuccessJobResult(result)
	if err != nil {
		jobResult = protocol.NewErrorJobResult(err.Error())
	}
	runningJobs, freeSlots := capacitySnapshot(w.Concurrency, slots)
	w.reportJobError(done, jobErr, outbound, protocol.NewJobResultMessage(
		m.JobId,
		m.DispatchId,
		jobResult,
		runningJobs,
		freeSlots,
	))
}

func capacitySnapshot(concurrency uint32, slots chan struct{}) (runningJobs uint32, freeSlots uint32) {
	runningJobs = uint32(len(slots))
	return runningJobs, concurrency - runningJobs
}

func (w *Worker[T]) reportJobError(
	done <-chan struct{},
	jobErr chan<- error,
	outbound chan<- outboundFrame,
	message protocol.JobResultMessage,
) {
	if err := sendAndWait(done, outbound, message); err != nil {
		select {
		case jobErr <- err:
		case <-done:
		}
	}
}
