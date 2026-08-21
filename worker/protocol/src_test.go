package protocol

import (
	"encoding/hex"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
)

const rustFramePrefix = "a27070726f746f636f6c5f76657273696f6e01677061796c6f6164"

func rustFixture(t *testing.T, payload string) []byte {
	t.Helper()
	body, err := hex.DecodeString(rustFramePrefix + payload)
	if err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	return body
}

func TestDecodeRustProtocolFixtures(t *testing.T) {
	fixtures := []struct {
		name    string
		payload string
		want    WorkerMessage
	}{
		{
			name:    "register",
			payload: "a564747970656872656769737465726b696e7374616e63655f696450000102030405060708090a0b0c0d0e0f6a71756575655f6e616d6565656d61696c6c72756e6e696e675f6a6f6273006a667265655f736c6f747301",
			want:    NewRegisterMessage(uuid.MustParse("00010203-0405-0607-0809-0a0b0c0d0e0f"), "email", 0, 1),
		},
		{
			name:    "job dispatch",
			payload: "a564747970656c6a6f625f6469737061746368666a6f625f6964076b64697370617463685f69646a64697370617463682d316f657865637574696f6e5f636f756e7401677061796c6f616443010203",
			want:    NewJobDispatchMessage(7, "dispatch-1", 1, []byte{1, 2, 3}),
		},
		{
			name:    "successful job result",
			payload: "a664747970656a6a6f625f726573756c74666a6f625f6964076b64697370617463685f69646a64697370617463682d3166726573756c74a26673746174757369737563636565646564677061796c6f6164430102036c72756e6e696e675f6a6f6273006a667265655f736c6f747301",
			want:    NewJobResultMessage(7, "dispatch-1", NewSuccessJobResult([]byte{1, 2, 3}), 0, 1),
		},
		{
			name:    "failed job result",
			payload: "a664747970656a6a6f625f726573756c74666a6f625f6964076b64697370617463685f69646a64697370617463682d3166726573756c74a266737461747573666661696c6564676d657373616765646e6f70656c72756e6e696e675f6a6f6273006a667265655f736c6f747301",
			want:    NewJobResultMessage(7, "dispatch-1", NewErrorJobResult("nope"), 0, 1),
		},
		{
			name:    "heartbeat",
			payload: "a1647479706569686561727462656174",
			want:    NewHeartbeatMessage(),
		},
		{
			name:    "drain",
			payload: "a1647479706565647261696e",
			want:    NewDrainMessage(),
		},
		{
			name:    "draining",
			payload: "a1647479706568647261696e696e67",
			want:    NewDrainingMessage(),
		},
		{
			name:    "registered",
			payload: "a264747970656a726567697374657265646a71756575655f6e616d6565656d61696c",
			want:    NewRegisteredMessage("email"),
		},
		{
			name:    "error",
			payload: "a36474797065656572726f7264636f64656464656e79676d657373616765646f6f7073",
			want:    NewErrorMessage("deny", "oops"),
		},
	}

	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			frame, err := DecodeWireFrame(rustFixture(t, fixture.payload))
			if err != nil {
				t.Fatalf("DecodeWireFrame() error = %v", err)
			}
			if frame.ProtocolVersion != ProtocolVersion {
				t.Fatalf("protocol version = %d", frame.ProtocolVersion)
			}
			if !sameMessage(frame.Payload, fixture.want) {
				t.Fatalf("message = %#v, want %#v", frame.Payload, fixture.want)
			}
		})
	}
}

func sameMessage(got, want WorkerMessage) bool {
	switch want := want.(type) {
	case RegisterMessage:
		value, ok := got.(RegisterMessage)
		return ok && value.InstanceId == want.InstanceId && value.QueueName == want.QueueName && value.RunningJobs == want.RunningJobs && value.FreeSlots == want.FreeSlots
	case JobDispatchMessage:
		value, ok := got.(JobDispatchMessage)
		return ok && value.JobId == want.JobId && value.DispatchId == want.DispatchId && value.ExecutionCount == want.ExecutionCount && string(value.Payload) == string(want.Payload)
	case JobResultMessage:
		value, ok := got.(JobResultMessage)
		return ok && value.JobId == want.JobId && value.DispatchId == want.DispatchId && value.RunningJobs == want.RunningJobs && value.FreeSlots == want.FreeSlots && value.Result.Status == want.Result.Status && string(value.Result.Payload) == string(want.Result.Payload) && value.Result.Message == want.Result.Message
	case HeartbeatMessage:
		_, ok := got.(HeartbeatMessage)
		return ok
	case DrainMessage:
		_, ok := got.(DrainMessage)
		return ok
	case DrainingMessage:
		_, ok := got.(DrainingMessage)
		return ok
	case RegisteredMessage:
		value, ok := got.(RegisteredMessage)
		return ok && value.QueueName == want.QueueName
	case ErrorMessage:
		value, ok := got.(ErrorMessage)
		return ok && value.Code == want.Code && value.Message == want.Message
	default:
		return false
	}
}

func TestGoEncodingMatchesRustByteStringAndResultShapes(t *testing.T) {
	dispatchBody, err := NewWireFrame(NewJobDispatchMessage(7, "dispatch-1", 1, []byte{1, 2, 3})).Encode()
	if err != nil {
		t.Fatal(err)
	}
	assertByteStringField(t, dispatchBody, "payload")

	for _, result := range []JobResult{
		NewSuccessJobResult([]byte{1, 2, 3}),
		NewErrorJobResult("nope"),
	} {
		body, err := NewWireFrame(NewJobResultMessage(7, "dispatch-1", result, 0, 1)).Encode()
		if err != nil {
			t.Fatal(err)
		}
		var frame struct {
			Payload cbor.RawMessage `cbor:"payload"`
		}
		if err := cbor.Unmarshal(body, &frame); err != nil {
			t.Fatal(err)
		}
		var message map[string]cbor.RawMessage
		if err := cbor.Unmarshal(frame.Payload, &message); err != nil {
			t.Fatal(err)
		}
		var encodedResult map[string]cbor.RawMessage
		if err := cbor.Unmarshal(message["result"], &encodedResult); err != nil {
			t.Fatal(err)
		}
		if result.Status == JobResultStatusSuccess {
			if _, exists := encodedResult["message"]; exists {
				t.Fatal("successful result contains message")
			}
			if encodedResult["payload"][0]>>5 != 2 {
				t.Fatalf("success payload major type = %d, want CBOR byte string", encodedResult["payload"][0]>>5)
			}
		} else if _, exists := encodedResult["payload"]; exists {
			t.Fatal("failed result contains payload")
		}
	}
}

func assertByteStringField(t *testing.T, body []byte, field string) {
	t.Helper()
	var frame struct {
		Payload cbor.RawMessage `cbor:"payload"`
	}
	if err := cbor.Unmarshal(body, &frame); err != nil {
		t.Fatal(err)
	}
	var message map[string]cbor.RawMessage
	if err := cbor.Unmarshal(frame.Payload, &message); err != nil {
		t.Fatal(err)
	}
	if message[field][0]>>5 != 2 {
		t.Fatalf("%s major type = %d, want CBOR byte string", field, message[field][0]>>5)
	}
}

func TestEncodeRejectsOtherProtocolVersions(t *testing.T) {
	frame := NewWireFrame(NewHeartbeatMessage())
	frame.ProtocolVersion = ProtocolVersion + 1
	if _, err := frame.Encode(); !errorsIs(err, ErrUnsupportedVersion) {
		t.Fatalf("Encode() error = %v, want unsupported version", err)
	}
}

func errorsIs(err, target error) bool {
	return err != nil && err.Error() == target.Error()
}
