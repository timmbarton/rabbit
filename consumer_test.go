package rabbit

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRandomizeConsumerName_Format(t *testing.T) {
	name := randomizeConsumerName("worker")
	// Должен быть формата "worker (XXXXXX)", где X — hex.
	if !strings.HasPrefix(name, "worker (") {
		t.Fatalf("unexpected prefix: %q", name)
	}
	if !strings.HasSuffix(name, ")") {
		t.Fatalf("unexpected suffix: %q", name)
	}
	// Суффикс длиной "XXXXXX" = 6.
	inner := name[len("worker ("):]
	inner = strings.TrimSuffix(inner, ")")
	if len(inner) != 6 {
		t.Fatalf("expected 6-char hex suffix, got %q (len=%d)", inner, len(inner))
	}
	for _, r := range inner {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			t.Fatalf("suffix %q is not hex", inner)
		}
	}
}

func TestRandomizeConsumerName_Unique(t *testing.T) {
	seen := make(map[string]bool)
	duplicates := 0
	for i := 0; i < 100; i++ {
		n := randomizeConsumerName("x")
		if seen[n] {
			duplicates++
		}
		seen[n] = true
	}
	// 6 hex символов = 16M комбинаций, 100 попыток — коллизии крайне маловероятны.
	if duplicates > 2 {
		t.Fatalf("too many duplicates (%d) in 100 generations", duplicates)
	}
}

func TestDeliveryAttempts_NoHeader(t *testing.T) {
	msg := amqp.Delivery{}
	if got := deliveryAttempts(msg); got != 0 {
		t.Fatalf("want 0, got %d", got)
	}
}

func TestDeliveryAttempts_EmptyXDeath(t *testing.T) {
	msg := amqp.Delivery{Headers: amqp.Table{"x-death": []any{}}}
	if got := deliveryAttempts(msg); got != 0 {
		t.Fatalf("want 0, got %d", got)
	}
}

func TestDeliveryAttempts_SingleRecordInt64(t *testing.T) {
	msg := amqp.Delivery{Headers: amqp.Table{
		"x-death": []any{
			amqp.Table{"count": int64(3)},
		},
	}}
	if got := deliveryAttempts(msg); got != 3 {
		t.Fatalf("want 3, got %d", got)
	}
}

func TestDeliveryAttempts_MultipleRecords(t *testing.T) {
	msg := amqp.Delivery{Headers: amqp.Table{
		"x-death": []any{
			amqp.Table{"count": int64(2)},
			amqp.Table{"count": int32(5)},
			amqp.Table{"count": int(1)},
		},
	}}
	if got := deliveryAttempts(msg); got != 8 {
		t.Fatalf("want 8, got %d", got)
	}
}

func TestDeliveryAttempts_IgnoresMalformed(t *testing.T) {
	msg := amqp.Delivery{Headers: amqp.Table{
		"x-death": []any{
			"not a table",
			amqp.Table{"no-count": "oops"},
			amqp.Table{"count": "string"},
			amqp.Table{"count": int64(7)},
		},
	}}
	if got := deliveryAttempts(msg); got != 7 {
		t.Fatalf("want 7, got %d", got)
	}
}

func TestDeliveryAttempts_WrongHeaderType(t *testing.T) {
	msg := amqp.Delivery{Headers: amqp.Table{
		"x-death": "not a slice",
	}}
	if got := deliveryAttempts(msg); got != 0 {
		t.Fatalf("want 0, got %d", got)
	}
}

func TestBuildQueueArguments_Nil(t *testing.T) {
	c := &Consumer{cfg: ConnectorConfig{}}
	if got := c.buildQueueArguments(); got != nil {
		t.Fatalf("want nil for empty config, got %v", got)
	}
}

func TestBuildQueueArguments_DLXOnly(t *testing.T) {
	c := &Consumer{cfg: ConnectorConfig{
		DeadLetterExchange:   "dlx",
		DeadLetterRoutingKey: "dlq",
	}}
	args := c.buildQueueArguments()
	if args["x-dead-letter-exchange"] != "dlx" {
		t.Fatalf("DLX not set")
	}
	if args["x-dead-letter-routing-key"] != "dlq" {
		t.Fatalf("DLX routing key not set")
	}
}

func TestBuildQueueArguments_DLXWithoutRoutingKey(t *testing.T) {
	c := &Consumer{cfg: ConnectorConfig{DeadLetterExchange: "dlx"}}
	args := c.buildQueueArguments()
	if args["x-dead-letter-exchange"] != "dlx" {
		t.Fatalf("DLX not set")
	}
	if _, ok := args["x-dead-letter-routing-key"]; ok {
		t.Fatalf("routing key should not be set")
	}
}

func TestBuildQueueArguments_UserArgsOverrideDLX(t *testing.T) {
	c := &Consumer{cfg: ConnectorConfig{
		DeadLetterExchange: "dlx-default",
		QueueArguments: amqp.Table{
			"x-dead-letter-exchange": "dlx-custom",
			"x-max-length":           int64(1000),
		},
	}}
	args := c.buildQueueArguments()
	if args["x-dead-letter-exchange"] != "dlx-custom" {
		t.Fatalf("user args should override DLX, got %v", args["x-dead-letter-exchange"])
	}
	if args["x-max-length"] != int64(1000) {
		t.Fatalf("user args not present")
	}
}

func TestConsumer_AddSubscriber_Rejects_NilHandler(t *testing.T) {
	c := NewConsumer(minimalCfg())
	if err := c.AddSubscriber("q", "rk", nil); err == nil {
		t.Fatalf("expected error for nil handler")
	}
}

func TestConsumer_AddSubscriber_Rejects_EmptyQueue(t *testing.T) {
	c := NewConsumer(minimalCfg())
	if err := c.AddSubscriber("", "rk", dummyHandler); err == nil {
		t.Fatalf("expected error for empty queue")
	}
}

func TestConsumer_AddSubscriber_AfterStart_Rejects(t *testing.T) {
	c := NewConsumer(minimalCfg())
	// имитируем Start установкой флага; реальный Start требует рабочего брокера.
	c.started.Store(true)

	if err := c.AddSubscriber("q", "rk", dummyHandler); err != ErrConsumerAlreadyStarted {
		t.Fatalf("want ErrConsumerAlreadyStarted, got %v", err)
	}
}

func TestConsumer_AddSubscriber_BeforeStart_Accepts(t *testing.T) {
	c := NewConsumer(minimalCfg())
	if err := c.AddSubscriber("q1", "rk1", dummyHandler); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := c.AddSubscriber("q2", "", dummyHandler); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(c.subscribers) != 2 {
		t.Fatalf("expected 2 subscribers, got %d", len(c.subscribers))
	}
}

func TestConsumer_GetName_Default(t *testing.T) {
	c := NewConsumer(ConnectorConfig{})
	if c.GetName() != "AMQP Consumer" {
		t.Fatalf("unexpected default name: %s", c.GetName())
	}
}

func TestConsumer_GetName_Custom(t *testing.T) {
	c := NewConsumer(ConnectorConfig{Name: "worker"})
	if c.GetName() != "worker" {
		t.Fatalf("unexpected name: %s", c.GetName())
	}
}

func TestConsumer_Stop_NotStarted(t *testing.T) {
	c := NewConsumer(minimalCfg())
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("Stop on not-started should not error: %v", err)
	}
}

func dummyHandler(_ context.Context, _ amqp.Delivery) {}

// TestConsumer_deliverLoop_MaxAttemptsExceeded — проверяет, что при attempts >= max
// handler не вызывается, а Reject(false) делается через Acknowledger.
func TestConsumer_deliverLoop_MaxAttemptsExceeded(t *testing.T) {
	cfg := minimalCfg()
	cfg.MaxDeliveryAttempts = 3
	c := &Consumer{cfg: cfg}

	var handlerCalled atomic.Int32
	s := subscriber{
		queueName: "q",
		handler: func(_ context.Context, _ amqp.Delivery) {
			handlerCalled.Add(1)
		},
	}

	ack := &fakeAcknowledger{}
	msgs := make(chan amqp.Delivery, 1)
	msgs <- amqp.Delivery{
		Acknowledger: ack,
		DeliveryTag:  42,
		Headers: amqp.Table{
			"x-death": []any{
				amqp.Table{"count": int64(3)},
			},
		},
	}
	close(msgs)

	ctx := context.Background()
	drained := c.deliverLoop(ctx, s, msgs)
	if drained {
		t.Fatalf("expected drained=false (channel closed), got true")
	}
	if handlerCalled.Load() != 0 {
		t.Fatalf("handler should not be called when max attempts reached")
	}
	if ack.rejectCalled.Load() != 1 {
		t.Fatalf("expected 1 Reject call, got %d", ack.rejectCalled.Load())
	}
	if ack.lastRejectRequeue {
		t.Fatalf("expected Reject(requeue=false)")
	}
}

// TestConsumer_deliverLoop_UnderLimit — attempts < max, handler вызывается.
func TestConsumer_deliverLoop_UnderLimit(t *testing.T) {
	cfg := minimalCfg()
	cfg.MaxDeliveryAttempts = 5
	c := &Consumer{cfg: cfg}

	var handlerCalled atomic.Int32
	s := subscriber{
		queueName: "q",
		handler: func(_ context.Context, _ amqp.Delivery) {
			handlerCalled.Add(1)
		},
	}

	msgs := make(chan amqp.Delivery, 1)
	msgs <- amqp.Delivery{
		Acknowledger: &fakeAcknowledger{},
		Headers: amqp.Table{
			"x-death": []any{
				amqp.Table{"count": int64(2)},
			},
		},
	}
	close(msgs)

	c.deliverLoop(context.Background(), s, msgs)
	if handlerCalled.Load() != 1 {
		t.Fatalf("expected handler called once, got %d", handlerCalled.Load())
	}
}

// TestConsumer_deliverLoop_Cancel — ctx.Done прерывает loop.
func TestConsumer_deliverLoop_Cancel(t *testing.T) {
	c := &Consumer{cfg: minimalCfg()}
	s := subscriber{queueName: "q", handler: dummyHandler}

	msgs := make(chan amqp.Delivery) // not closed, not producing
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if drained := c.deliverLoop(ctx, s, msgs); !drained {
		t.Fatalf("expected drained=true on ctx cancel")
	}
}

// TestConsumer_deliverLoop_NoMaxAttempts — MaxDeliveryAttempts=0 отключает проверку.
func TestConsumer_deliverLoop_NoMaxAttempts(t *testing.T) {
	cfg := minimalCfg()
	cfg.MaxDeliveryAttempts = 0
	c := &Consumer{cfg: cfg}

	var handlerCalled atomic.Int32
	s := subscriber{
		queueName: "q",
		handler: func(_ context.Context, _ amqp.Delivery) {
			handlerCalled.Add(1)
		},
	}

	msgs := make(chan amqp.Delivery, 1)
	msgs <- amqp.Delivery{
		Headers: amqp.Table{
			"x-death": []any{
				amqp.Table{"count": int64(999)},
			},
		},
	}
	close(msgs)

	c.deliverLoop(context.Background(), s, msgs)
	if handlerCalled.Load() != 1 {
		t.Fatalf("handler should be called when MaxDeliveryAttempts=0, got %d calls", handlerCalled.Load())
	}
}
