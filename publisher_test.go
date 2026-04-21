package rabbit

import (
	"context"
	"testing"
)

func TestNewMessageID_Unique(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id, err := newMessageID()
		if err != nil {
			t.Fatalf("newMessageID error: %v", err)
		}
		if len(id) != 16 {
			t.Fatalf("expected 16 hex chars, got %d (%q)", len(id), id)
		}
		if seen[id] {
			t.Fatalf("duplicate message id %s", id)
		}
		seen[id] = true
	}
}

func TestNewMessageID_OnlyHex(t *testing.T) {
	id, err := newMessageID()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, r := range id {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			t.Fatalf("non-hex char %q in id %q", r, id)
		}
	}
}

func TestPublisher_GetName_Default(t *testing.T) {
	p := NewPublisher(ConnectorConfig{})
	if p.GetName() != "AMQP Publisher" {
		t.Fatalf("unexpected default name: %s", p.GetName())
	}
}

func TestPublisher_GetName_Custom(t *testing.T) {
	p := NewPublisher(ConnectorConfig{Name: "sender"})
	if p.GetName() != "sender" {
		t.Fatalf("unexpected name: %s", p.GetName())
	}
}

func TestPublisher_GetOrCreateChannelSlot_CreatesOnce(t *testing.T) {
	p := NewPublisher(minimalCfg())

	s1 := p.getOrCreateChannelSlot("q1")
	s2 := p.getOrCreateChannelSlot("q1")
	if s1 != s2 {
		t.Fatalf("expected same slot for same key")
	}

	s3 := p.getOrCreateChannelSlot("q2")
	if s3 == s1 {
		t.Fatalf("different keys should produce different slots")
	}

	if len(p.channels) != 2 {
		t.Fatalf("expected 2 slots, got %d", len(p.channels))
	}
}

func TestPublisher_Stop_Idempotent_NotStarted(t *testing.T) {
	// Stop без Start не должен паниковать.
	// С ownConn=true и незапущенным connector'ом Stop вернёт nil (started=false).
	p := NewPublisher(minimalCfg())
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop before Start should not error: %v", err)
	}
}

func TestNewPublisherWithConnector_UsesSharedConn(t *testing.T) {
	conn := NewConnector(minimalCfg())
	p := NewPublisherWithConnector(conn)
	if p.ownConn {
		t.Fatalf("Publisher with shared connector must not own it")
	}
	if p.conn != conn {
		t.Fatalf("connector not shared")
	}

	// Start/Stop для shared не должны трогать connector.
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start with shared conn should be no-op: %v", err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop with shared conn should be no-op: %v", err)
	}
}

func TestNewConsumerWithConnector_UsesSharedConn(t *testing.T) {
	conn := NewConnector(minimalCfg())
	c := NewConsumerWithConnector(conn)
	if c.ownConn {
		t.Fatalf("Consumer with shared connector must not own it")
	}
	if c.conn != conn {
		t.Fatalf("connector not shared")
	}
}
