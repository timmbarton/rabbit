package rabbit

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestJitter_ReturnsZeroForZero(t *testing.T) {
	if j := jitter(0); j != 0 {
		t.Fatalf("expected 0, got %v", j)
	}
}

func TestJitter_Bounded(t *testing.T) {
	d := 100 * time.Millisecond
	for i := 0; i < 1000; i++ {
		j := jitter(d)
		if j < 0 || j >= d/2 {
			t.Fatalf("jitter %v out of [0, %v)", j, d/2)
		}
	}
}

func TestConnector_Start_DoubleReturnsError(t *testing.T) {
	c := NewConnector(minimalCfg())
	// Подменяем dialFn на заглушку, возвращающую ошибку — начальный connectOnce провалится.
	c.dialFn = failingDial
	// Ожидаем: первый Start вернёт ошибку (не смог подключиться), но started снова false.
	if err := c.Start(context.Background()); err == nil {
		t.Fatalf("expected dial failure on first Start")
	}
	if c.started.Load() {
		t.Fatalf("started flag should be reset on failure")
	}

	// Снова пробуем — опять failing.
	if err := c.Start(context.Background()); err == nil {
		t.Fatalf("expected dial failure on second Start")
	}
}

func TestConnector_GetName_Default(t *testing.T) {
	c := NewConnector(ConnectorConfig{})
	if got := c.GetName(); got != "AMQP Connector" {
		t.Fatalf("unexpected default name: %s", got)
	}
}

func TestConnector_GetName_FromConfig(t *testing.T) {
	c := NewConnector(ConnectorConfig{Name: "my-broker"})
	if got := c.GetName(); got != "my-broker" {
		t.Fatalf("unexpected name: %s", got)
	}
}

func TestConnector_Stop_WhenNotStarted(t *testing.T) {
	c := NewConnector(minimalCfg())
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("Stop on not-started connector should not error: %v", err)
	}
}

func TestConnector_connectOnce_RespectsContext(t *testing.T) {
	cfg := minimalCfg()
	cfg.ReconnectionAttempts = 10
	cfg.InitialReconnectWait = 50 // ms
	cfg.MaxReconnectWait = 50
	c := NewConnector(cfg)
	c.dialFn = failingDial

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := c.connectOnce(ctx)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("expected error due to context timeout")
	}
	// Должен упасть быстрее, чем полный цикл из 10 попыток по 50ms.
	if elapsed > 500*time.Millisecond {
		t.Fatalf("connectOnce did not respect ctx, elapsed=%v", elapsed)
	}
}

func minimalCfg() ConnectorConfig {
	return ConnectorConfig{
		Name:                 "test",
		ReconnectionAttempts: 2,
		InitialReconnectWait: 10, // ms
		MaxReconnectWait:     20, // ms
		URI: URIConfig{
			Host: "127.0.0.1", Port: 5672, Username: "u", Password: "p", Vhost: "/",
		},
	}
}

// failingDial — хук для тестов: всегда возвращает ошибку, не пытаясь открыть TCP.
func failingDial(_ string) (*amqp.Connection, error) {
	return nil, errStubDialFailed
}

var errStubDialFailed = errors.New("stub dial failure")
