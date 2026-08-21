package sdk

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lghtr35/maqistor-go/worker/protocol"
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

func TestRunWithContextCancelsDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		time.Sleep(5 * time.Second)
	}()

	certs := writeTestWorkerCerts(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancelled before dial; DialContext must not hang
	worker := NewWorker(
		WorkerConnection{
			MaqistorAddr:   ln.Addr().String(),
			ServerName:     "maqistor.test",
			CaCertPath:     certs.caPath,
			ClientCertPath: certs.certPath,
			ClientKeyPath:  certs.keyPath,
		},
		"email",
		1,
		func(Job[any]) ([]byte, error) { return nil, nil },
	)

	err = worker.RunWithContext(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunWithContext() error = %v, want context.Canceled", err)
	}
}

func TestExecuteJobRecoversHandlerPanic(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	worker := NewWorker(WorkerConnection{}, "email", 1, func(Job[any]) ([]byte, error) {
		calls++
		if calls == 1 {
			panic("boom")
		}
		return []byte("ok"), nil
	})
	runResult := make(chan error, 1)
	go func() { runResult <- worker.runWithConn(client, ctx) }()

	reader := bufio.NewReader(server)
	writer := bufio.NewWriter(server)
	_ = readFrameBefore(t, reader)
	writeTestFrame(t, writer, protocol.NewRegisteredMessage("email"))
	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(1, "panic-job", 1, []byte("null")))

	frame := readFrameBefore(t, reader)
	result, ok := frame.Payload.(protocol.JobResultMessage)
	if !ok {
		t.Fatalf("frame = %T, want job result", frame.Payload)
	}
	if result.Result.Status != protocol.JobResultStatusError || !strings.Contains(result.Result.Message, "handler panic") {
		t.Fatalf("panic result = %#v", result)
	}

	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(2, "ok-job", 1, []byte("null")))
	frame = readFrameBefore(t, reader)
	result, ok = frame.Payload.(protocol.JobResultMessage)
	if !ok || result.JobId != 2 || result.Result.Status != protocol.JobResultStatusSuccess {
		t.Fatalf("second result = %#v", frame.Payload)
	}

	cancel()
	_ = readFrameBefore(t, reader) // drain
	writeTestFrame(t, writer, protocol.NewDrainingMessage())

	select {
	case err := <-runResult:
		if err != nil {
			t.Fatalf("RunWithContext() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext() did not complete")
	}
}

func TestDispatchFailsFastWhenAtCapacity(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	handlerCalls := 0
	worker := NewWorker(WorkerConnection{}, "email", 1, func(Job[any]) ([]byte, error) {
		handlerCalls++
		close(started)
		<-release
		return []byte("ok"), nil
	})
	runResult := make(chan error, 1)
	go func() { runResult <- worker.runWithConn(client, ctx) }()

	reader := bufio.NewReader(server)
	writer := bufio.NewWriter(server)
	_ = readFrameBefore(t, reader)
	writeTestFrame(t, writer, protocol.NewRegisteredMessage("email"))
	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(1, "blocking", 1, []byte("null")))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}

	writeTestFrame(t, writer, protocol.NewJobDispatchMessage(2, "overflow", 1, []byte("null")))
	frame := readFrameBefore(t, reader)
	result, ok := frame.Payload.(protocol.JobResultMessage)
	if !ok {
		t.Fatalf("frame = %T, want job result", frame.Payload)
	}
	if result.JobId != 2 || result.Result.Status != protocol.JobResultStatusError || result.Result.Message != "worker at capacity" {
		t.Fatalf("overflow result = %#v", result)
	}
	if handlerCalls != 1 {
		t.Fatalf("handlerCalls = %d, want 1", handlerCalls)
	}

	close(release)
	frame = readFrameBefore(t, reader)
	result, ok = frame.Payload.(protocol.JobResultMessage)
	if !ok || result.JobId != 1 || result.Result.Status != protocol.JobResultStatusSuccess {
		t.Fatalf("blocking job result = %#v", frame.Payload)
	}

	cancel()
	_ = readFrameBefore(t, reader)
	writeTestFrame(t, writer, protocol.NewDrainingMessage())

	select {
	case err := <-runResult:
		if err != nil {
			t.Fatalf("RunWithContext() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("RunWithContext() did not complete")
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

type testWorkerCerts struct {
	caPath   string
	certPath string
	keyPath  string
}

func writeTestWorkerCerts(t *testing.T) testWorkerCerts {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "worker"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caTemplate, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	writePEM(t, caPath, "CERTIFICATE", caDER)
	writePEM(t, certPath, "CERTIFICATE", clientDER)
	keyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, keyPath, "EC PRIVATE KEY", keyDER)

	if _, err := tls.LoadX509KeyPair(certPath, keyPath); err != nil {
		t.Fatal(err)
	}

	return testWorkerCerts{caPath: caPath, certPath: certPath, keyPath: keyPath}
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := pem.Encode(f, &pem.Block{Type: typ, Bytes: der}); err != nil {
		t.Fatal(err)
	}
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
