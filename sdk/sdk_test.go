package sdk

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/lghtr35/maqistor-go/protocol"
)

func TestRunWithContextDrainsPreAcknowledgementDispatch(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := NewWorker(WorkerConnection{}, "email", 1, func(Job[any]) ([]byte, error) {
		return []byte("ok"), nil
	})
	runResult := make(chan error, 1)
	go func() { runResult <- worker.runWithConn(client, ctx) }()

	reader := bufio.NewReader(server)
	writer := bufio.NewWriter(server)
	frame := readFrameBefore(t, reader)
	if _, ok := frame.Payload.(protocol.RegisterMessage); !ok {
		t.Fatalf("first frame = %T, want register", frame.Payload)
	}
	writeTestFrame(t, writer, protocol.NewRegisteredMessage("email"))

	cancel()
	frame = readFrameBefore(t, reader)
	if _, ok := frame.Payload.(protocol.DrainMessage); !ok {
		t.Fatalf("shutdown frame = %T, want drain", frame.Payload)
	}

	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(7, "dispatch-7", 1, []byte("null")))
	writeTestFrame(t, writer, protocol.NewDrainingMessage())

	frame = readFrameBefore(t, reader)
	result, ok := frame.Payload.(protocol.JobResultMessage)
	if !ok {
		t.Fatalf("completion frame = %T, want job result", frame.Payload)
	}
	if result.JobId != 7 || result.DispatchId != "dispatch-7" || result.Result.Status != protocol.JobResultStatusSuccess {
		t.Fatalf("job result = %#v", result)
	}

	select {
	case err := <-runResult:
		if err != nil {
			t.Fatalf("RunWithContext() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext() did not complete drain")
	}
}

func TestRunWithContextRejectsDispatchAfterDraining(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	worker := NewWorker(WorkerConnection{}, "email", 1, func(Job[any]) ([]byte, error) {
		close(started)
		<-release
		return []byte("ok"), nil
	})
	runResult := make(chan error, 1)
	go func() { runResult <- worker.runWithConn(client, ctx) }()

	reader := bufio.NewReader(server)
	writer := bufio.NewWriter(server)
	_ = readFrameBefore(t, reader) // register
	writeTestFrame(t, writer, protocol.NewRegisteredMessage("email"))
	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(1, "before-drain", 1, []byte("null")))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}

	cancel()
	frame := readFrameBefore(t, reader)
	if _, ok := frame.Payload.(protocol.DrainMessage); !ok {
		t.Fatalf("shutdown frame = %T, want drain", frame.Payload)
	}
	writeTestFrame(t, writer, protocol.NewDrainingMessage())
	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(2, "after-drain", 1, []byte("null")))

	select {
	case err := <-runResult:
		if !errors.Is(err, protocol.ErrMalformed) {
			t.Fatalf("RunWithContext() error = %v, want malformed frame", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext() accepted post-drain dispatch")
	}
	close(release)
}

func TestRunWithContextValidatesConfiguration(t *testing.T) {
	worker := NewWorker(WorkerConnection{}, "email", 0, func(Job[any]) ([]byte, error) { return nil, nil })
	if err := worker.RunWithContext(context.Background()); !errors.Is(err, ErrInvalidConcurrency) {
		t.Fatalf("zero concurrency error = %v", err)
	}

	worker = NewWorker[any](WorkerConnection{}, "email", 1, nil)
	if err := worker.RunWithContext(context.Background()); !errors.Is(err, ErrNilHandler) {
		t.Fatalf("nil handler error = %v", err)
	}
}

func TestRunWithContextDoesNotSucceedWhenDrainWriteFails(t *testing.T) {
	reader, writer := io.Pipe()
	conn := &failAfterFirstWriteConn{reader: reader}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := NewWorker(WorkerConnection{}, "email", 1, func(Job[any]) ([]byte, error) { return nil, nil })
	runResult := make(chan error, 1)
	go func() { runResult <- worker.runWithConn(conn, ctx) }()

	var registered bytes.Buffer
	registeredWriter := bufio.NewWriter(&registered)
	if err := protocol.WriteFrame(registeredWriter, protocol.NewWireFrame(protocol.NewRegisteredMessage("email"))); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(registered.Bytes()); err != nil {
		t.Fatal(err)
	}
	cancel()

	select {
	case err := <-runResult:
		if !errors.Is(err, errTestWriteFailure) {
			t.Fatalf("RunWithContext() error = %v, want write failure", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext() did not return the drain write failure")
	}
}

var errTestWriteFailure = errors.New("test write failure")

type failAfterFirstWriteConn struct {
	reader *io.PipeReader
	writes int
}

func (c *failAfterFirstWriteConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *failAfterFirstWriteConn) Write(p []byte) (int, error) {
	c.writes++
	if c.writes > 1 {
		return 0, errTestWriteFailure
	}
	return len(p), nil
}

func (c *failAfterFirstWriteConn) Close() error {
	return c.reader.Close()
}

func readFrameBefore(t *testing.T, reader *bufio.Reader) protocol.WireFrame {
	t.Helper()
	result := make(chan struct {
		frame protocol.WireFrame
		err   error
	}, 1)
	go func() {
		frame, err := protocol.ReadFrame(reader)
		result <- struct {
			frame protocol.WireFrame
			err   error
		}{frame, err}
	}()
	select {
	case result := <-result:
		if result.err != nil {
			t.Fatalf("ReadFrame() error = %v", result.err)
		}
		return result.frame
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for frame")
		return protocol.WireFrame{}
	}
}

func writeTestFrame(t *testing.T, writer *bufio.Writer, message protocol.WorkerMessage) {
	t.Helper()
	if err := protocol.WriteFrame(writer, protocol.NewWireFrame(message)); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}
}
