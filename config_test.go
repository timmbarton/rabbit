package rabbit

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestGetURI_DefaultAMQP(t *testing.T) {
	cfg := ConnectorConfig{
		URI: URIConfig{
			Host:     "localhost",
			Port:     5672,
			Username: "u",
			Password: "p",
			Vhost:    "/",
		},
	}
	uri := cfg.getURI()
	if uri.Scheme != schemeAMQP {
		t.Fatalf("expected scheme %q, got %q", schemeAMQP, uri.Scheme)
	}
}

func TestGetURI_TLSByFlag(t *testing.T) {
	cfg := ConnectorConfig{
		UseTLS: true,
		URI: URIConfig{
			Host: "h", Port: 5672, Username: "u", Password: "p", Vhost: "/",
		},
	}
	if cfg.getURI().Scheme != schemeAMQPS {
		t.Fatalf("expected amqps via UseTLS flag")
	}
}

func TestGetURI_TLSByPort5671(t *testing.T) {
	cfg := ConnectorConfig{
		URI: URIConfig{
			Host: "h", Port: amqpsPort, Username: "u", Password: "p", Vhost: "/",
		},
	}
	if cfg.getURI().Scheme != schemeAMQPS {
		t.Fatalf("expected amqps via port 5671")
	}
}

func TestGetURI_TLSByCACertFile(t *testing.T) {
	cfg := ConnectorConfig{
		URI: URIConfig{
			Host: "h", Port: 5672, Username: "u", Password: "p", Vhost: "/",
			CACertFile: "/etc/ca.pem",
		},
	}
	if cfg.getURI().Scheme != schemeAMQPS {
		t.Fatalf("expected amqps via CACertFile")
	}
}

func TestGetURI_TLSByCertFile(t *testing.T) {
	cfg := ConnectorConfig{
		URI: URIConfig{
			Host: "h", Port: 5672, Username: "u", Password: "p", Vhost: "/",
			CertFile: "/etc/client.pem",
		},
	}
	if cfg.getURI().Scheme != schemeAMQPS {
		t.Fatalf("expected amqps via CertFile")
	}
}

func TestGetURI_PreservesFields(t *testing.T) {
	cfg := ConnectorConfig{
		URI: URIConfig{
			Host: "broker.example.com", Port: 5672,
			Username: "usr", Password: "pwd", Vhost: "/vh",
			CertFile: "cert", CACertFile: "ca", KeyFile: "key", ServerName: "sn",
		},
	}
	uri := cfg.getURI()
	if uri.Host != "broker.example.com" || uri.Port != 5672 ||
		uri.Username != "usr" || uri.Password != "pwd" || uri.Vhost != "/vh" ||
		uri.CertFile != "cert" || uri.CACertFile != "ca" ||
		uri.KeyFile != "key" || uri.ServerName != "sn" {
		t.Fatalf("URI fields not preserved: %+v", uri)
	}
}

func TestInitialReconnectWait_Default(t *testing.T) {
	cfg := ConnectorConfig{InitialReconnectWait: 0}
	if cfg.initialReconnectWait() != defaultInitialReconnectWait {
		t.Fatalf("expected default %v", defaultInitialReconnectWait)
	}
}

func TestInitialReconnectWait_Custom(t *testing.T) {
	cfg := ConnectorConfig{InitialReconnectWait: 250}
	got := cfg.initialReconnectWait()
	want := 250 * time.Millisecond
	if got != want {
		t.Fatalf("want %v got %v", want, got)
	}
}

func TestMaxReconnectWait_Default(t *testing.T) {
	cfg := ConnectorConfig{MaxReconnectWait: 0}
	if cfg.maxReconnectWait() != defaultMaxReconnectWait {
		t.Fatalf("want default %v got %v", defaultMaxReconnectWait, cfg.maxReconnectWait())
	}
}

func TestPrefetchCount_Default(t *testing.T) {
	cfg := ConnectorConfig{Prefetch: 0}
	if cfg.prefetchCount() != defaultPrefetch {
		t.Fatalf("want default prefetch %d got %d", defaultPrefetch, cfg.prefetchCount())
	}
}

func TestPrefetchCount_Custom(t *testing.T) {
	cfg := ConnectorConfig{Prefetch: 42}
	if cfg.prefetchCount() != 42 {
		t.Fatalf("want 42 got %d", cfg.prefetchCount())
	}
}

func TestPublishAckTimeout_Default(t *testing.T) {
	cfg := ConnectorConfig{}
	if cfg.publishAckTimeout() != defaultPublishAckTimeout {
		t.Fatalf("want default %v", defaultPublishAckTimeout)
	}
}

func TestStopTimeout_Default(t *testing.T) {
	cfg := ConnectorConfig{}
	if cfg.stopTimeout() != defaultStopTimeout {
		t.Fatalf("want default %v", defaultStopTimeout)
	}
}

func TestResolvedExchangeType_Empty(t *testing.T) {
	cfg := ConnectorConfig{Exchange: ""}
	if cfg.resolvedExchangeType() != "" {
		t.Fatalf("expected empty exchange type when Exchange is empty")
	}
}

func TestResolvedExchangeType_DefaultDirect(t *testing.T) {
	cfg := ConnectorConfig{Exchange: "ex", ExchangeType: ""}
	if cfg.resolvedExchangeType() != ExchangeTypeDirect {
		t.Fatalf("want direct by default")
	}
}

func TestResolvedExchangeType_ExplicitTopic(t *testing.T) {
	cfg := ConnectorConfig{Exchange: "ex", ExchangeType: ExchangeTypeTopic}
	if cfg.resolvedExchangeType() != ExchangeTypeTopic {
		t.Fatalf("want topic")
	}
}

// Covers that amqp.URI.String() emits the correct scheme (sanity smoke test).
func TestGetURI_StringContainsScheme(t *testing.T) {
	cfg := ConnectorConfig{
		UseTLS: true,
		URI: URIConfig{
			Host: "h", Port: 5671, Username: "u", Password: "p", Vhost: "/",
		},
	}
	s := cfg.getURI().String()
	if len(s) < len("amqps://") || s[:8] != "amqps://" {
		t.Fatalf("expected amqps:// prefix, got %q", s)
	}
}

// ensure we don't depend on amqp package at compile-time only for types unused
var _ = amqp.Table{}
