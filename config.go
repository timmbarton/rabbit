package rabbit

import (
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	contentTypeJson = "application/json"

	schemeAMQP  = "amqp"
	schemeAMQPS = "amqps"

	defaultPrefetch             = 100
	defaultInitialReconnectWait = 500 * time.Millisecond
	defaultMaxReconnectWait     = 30 * time.Second
	defaultPublishAckTimeout    = 5 * time.Second
	defaultStopTimeout          = 10 * time.Second

	// TLS default AMQPS port
	amqpsPort = 5671
)

// ExchangeType — тип exchange в AMQP.
type ExchangeType = string

const (
	ExchangeTypeDirect  ExchangeType = "direct"
	ExchangeTypeTopic   ExchangeType = "topic"
	ExchangeTypeFanout  ExchangeType = "fanout"
	ExchangeTypeHeaders ExchangeType = "headers"
)

// URIConfig — параметры подключения к брокеру.
type URIConfig struct {
	Host     string `validate:"required"`
	Port     int    `validate:"required,min=0"`
	Username string `validate:"required"`
	Password string `validate:"required"`
	Vhost    string `validate:"required"`

	CertFile   string // client TLS auth - path to certificate (PEM)
	CACertFile string // client TLS auth - path to CA certificate (PEM)
	KeyFile    string // client TLS auth - path to private key (PEM)
	ServerName string // client TLS auth - server name
}

// ConnectorConfig — конфигурация подключения к AMQP-брокеру и поведения библиотеки.
type ConnectorConfig struct {
	Name                 string `validate:"required"`
	ReconnectionAttempts int    `validate:"required,min=1"`
	InitialReconnectWait int    `validate:"min=0"` // в миллисекундах
	MaxReconnectWait     int    `validate:"min=0"` // в миллисекундах

	// UseTLS — явный флаг принудительного использования amqps://.
	// Если true, либо если задан CertFile/CACertFile, либо Port == 5671 —
	// будет использована TLS-схема.
	UseTLS bool

	URI URIConfig `validate:"required"`

	// Exchange — имя exchange для публикации и bind'ов.
	// Если пусто, используется default exchange (routing key = queue name).
	Exchange string

	// ExchangeType — direct / topic / fanout / headers.
	// Применяется только если Exchange != "". Default — "direct".
	ExchangeType ExchangeType `validate:"omitempty,oneof=direct topic fanout headers"`

	// UseDurableQueues — декларировать очереди и exchange как durable.
	UseDurableQueues bool

	// Prefetch — QoS prefetch count для consumer'а.
	// Если 0, используется defaultPrefetch (100).
	Prefetch int `validate:"min=0"`

	// QueueArguments — аргументы, применяемые ко всем декларируемым очередям.
	// Мёржатся с аргументами DLX (DLX имеет приоритет только если пользователь
	// не задал соответствующие ключи).
	QueueArguments amqp.Table

	// DeadLetterExchange — exchange, куда отправляются сообщения при Reject(false).
	DeadLetterExchange string

	// DeadLetterRoutingKey — опциональный routing key для DLX.
	DeadLetterRoutingKey string

	// MaxDeliveryAttempts — после скольких неудачных обработок сообщение
	// уходит в DLX (через Reject(false)). 0 = disabled (бесконечный requeue,
	// как в старой версии). Счётчик берётся из header "x-death".
	MaxDeliveryAttempts int `validate:"min=0"`

	// PublisherConfirms — включить publisher confirms (подтверждение брокером).
	PublisherConfirms bool

	// PublishAckTimeout — таймаут ожидания подтверждения публикации от брокера.
	// Применяется только если PublisherConfirms == true. Default — 5s.
	PublishAckTimeout time.Duration

	// StopTimeout — таймаут graceful shutdown. Default — 10s.
	StopTimeout time.Duration
}

// getURI конвертирует ConnectorConfig в amqp.URI и подбирает схему (amqp/amqps).
func (c *ConnectorConfig) getURI() amqp.URI {
	scheme := schemeAMQP
	if c.UseTLS || c.URI.CertFile != "" || c.URI.CACertFile != "" || c.URI.Port == amqpsPort {
		scheme = schemeAMQPS
	}

	return amqp.URI{
		Scheme:     scheme,
		Host:       c.URI.Host,
		Port:       c.URI.Port,
		Username:   c.URI.Username,
		Password:   c.URI.Password,
		Vhost:      c.URI.Vhost,
		CertFile:   c.URI.CertFile,
		CACertFile: c.URI.CACertFile,
		KeyFile:    c.URI.KeyFile,
		ServerName: c.URI.ServerName,
	}
}

// initialReconnectWait возвращает начальный wait с учётом дефолта.
func (c *ConnectorConfig) initialReconnectWait() time.Duration {
	if c.InitialReconnectWait <= 0 {
		return defaultInitialReconnectWait
	}
	return time.Duration(c.InitialReconnectWait) * time.Millisecond
}

// maxReconnectWait возвращает максимальный wait с учётом дефолта.
func (c *ConnectorConfig) maxReconnectWait() time.Duration {
	if c.MaxReconnectWait <= 0 {
		return defaultMaxReconnectWait
	}
	return time.Duration(c.MaxReconnectWait) * time.Millisecond
}

// prefetchCount возвращает prefetch с учётом дефолта.
func (c *ConnectorConfig) prefetchCount() int {
	if c.Prefetch <= 0 {
		return defaultPrefetch
	}
	return c.Prefetch
}

// publishAckTimeout возвращает таймаут с учётом дефолта.
func (c *ConnectorConfig) publishAckTimeout() time.Duration {
	if c.PublishAckTimeout <= 0 {
		return defaultPublishAckTimeout
	}
	return c.PublishAckTimeout
}

// stopTimeout возвращает таймаут graceful shutdown с учётом дефолта.
func (c *ConnectorConfig) stopTimeout() time.Duration {
	if c.StopTimeout <= 0 {
		return defaultStopTimeout
	}
	return c.StopTimeout
}

// resolvedExchangeType возвращает ExchangeType с учётом дефолта (direct).
// Вернёт пустую строку, если Exchange не задан (значит ExchangeDeclare не нужен).
func (c *ConnectorConfig) resolvedExchangeType() ExchangeType {
	if c.Exchange == "" {
		return ""
	}
	if c.ExchangeType == "" {
		return ExchangeTypeDirect
	}
	return c.ExchangeType
}
