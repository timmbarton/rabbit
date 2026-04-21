package rabbit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// fakeAcknowledger — реализация amqp.Acknowledger для тестов.
type fakeAcknowledger struct {
	ackCalled    atomic.Int32
	nackCalled   atomic.Int32
	rejectCalled atomic.Int32

	lastAckMultiple   bool
	lastNackRequeue   bool
	lastRejectRequeue bool

	failAck    bool
	failReject bool
}

func (f *fakeAcknowledger) Ack(_ uint64, multiple bool) error {
	f.ackCalled.Add(1)
	f.lastAckMultiple = multiple
	if f.failAck {
		return errors.New("ack failed")
	}
	return nil
}

func (f *fakeAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	f.nackCalled.Add(1)
	f.lastNackRequeue = requeue
	return nil
}

func (f *fakeAcknowledger) Reject(_ uint64, requeue bool) error {
	f.rejectCalled.Add(1)
	f.lastRejectRequeue = requeue
	if f.failReject {
		return errors.New("reject failed")
	}
	return nil
}

type testPayload struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

func TestNewHandler_SuccessAcks(t *testing.T) {
	ack := &fakeAcknowledger{}
	h := NewHandler(func(_ context.Context, _ *testPayload) error {
		return nil
	})

	msg := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"id":1,"name":"x"}`),
	}
	h(context.Background(), msg)

	if ack.ackCalled.Load() != 1 {
		t.Fatalf("expected Ack once, got %d", ack.ackCalled.Load())
	}
	if ack.rejectCalled.Load() != 0 {
		t.Fatalf("expected no Reject")
	}
}

func TestNewHandler_HandlerError_RejectsWithRequeue_Default(t *testing.T) {
	ack := &fakeAcknowledger{}
	h := NewHandler(func(_ context.Context, _ *testPayload) error {
		return errors.New("boom")
	})

	msg := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"id":1}`),
	}
	h(context.Background(), msg)

	if ack.rejectCalled.Load() != 1 {
		t.Fatalf("expected Reject once, got %d", ack.rejectCalled.Load())
	}
	if !ack.lastRejectRequeue {
		t.Fatalf("expected requeue=true by default")
	}
	if ack.ackCalled.Load() != 0 {
		t.Fatalf("should not Ack on handler error")
	}
}

func TestNewHandler_HandlerError_NoRequeueOption(t *testing.T) {
	ack := &fakeAcknowledger{}
	h := NewHandler(
		func(_ context.Context, _ *testPayload) error {
			return errors.New("boom")
		},
		WithRequeueOnError(false),
	)

	msg := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"id":1}`),
	}
	h(context.Background(), msg)

	if ack.rejectCalled.Load() != 1 {
		t.Fatalf("expected Reject once")
	}
	if ack.lastRejectRequeue {
		t.Fatalf("expected requeue=false")
	}
}

func TestNewHandler_UnmarshalError_RejectsWithoutRequeue(t *testing.T) {
	ack := &fakeAcknowledger{}
	var handlerCalled atomic.Bool
	h := NewHandler(func(_ context.Context, _ *testPayload) error {
		handlerCalled.Store(true)
		return nil
	})

	msg := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`not json`),
	}
	h(context.Background(), msg)

	if handlerCalled.Load() {
		t.Fatalf("handler should not be called on bad JSON")
	}
	if ack.rejectCalled.Load() != 1 {
		t.Fatalf("expected Reject once")
	}
	if ack.lastRejectRequeue {
		t.Fatalf("unmarshal error must not requeue")
	}
	if ack.ackCalled.Load() != 0 {
		t.Fatalf("should not Ack on unmarshal error")
	}
}

func TestNewHandler_AckFailureDoesNotPanic(t *testing.T) {
	ack := &fakeAcknowledger{failAck: true}
	h := NewHandler(func(_ context.Context, _ *testPayload) error {
		return nil
	})

	// Не должно паниковать.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("handler panicked: %v", r)
		}
	}()

	h(context.Background(), amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"id":1}`),
	})

	if ack.ackCalled.Load() != 1 {
		t.Fatalf("Ack was attempted")
	}
}

func TestNewHandler_PayloadDeserializedCorrectly(t *testing.T) {
	ack := &fakeAcknowledger{}
	var captured testPayload
	h := NewHandler(func(_ context.Context, p *testPayload) error {
		captured = *p
		return nil
	})

	h(context.Background(), amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte(`{"id":42,"name":"alpha"}`),
	})

	if captured.ID != 42 || captured.Name != "alpha" {
		t.Fatalf("unexpected payload: %+v", captured)
	}
}

func TestHandlerOptions_Defaults(t *testing.T) {
	opts := HandlerOptions{}
	// applied via NewHandler path, we test direct struct defaults too
	if opts.LogBody {
		t.Fatalf("LogBody should default to false")
	}
	if opts.RequeueOnError {
		t.Fatalf("RequeueOnError default value inside struct is zero; set via NewHandler")
	}
}

func TestWithLogBody_SetsOption(t *testing.T) {
	opts := HandlerOptions{}
	WithLogBody(true)(&opts)
	if !opts.LogBody {
		t.Fatalf("WithLogBody(true) did not set flag")
	}
}

func TestWithRequeueOnError_SetsOption(t *testing.T) {
	opts := HandlerOptions{RequeueOnError: true}
	WithRequeueOnError(false)(&opts)
	if opts.RequeueOnError {
		t.Fatalf("WithRequeueOnError(false) did not unset flag")
	}
}
