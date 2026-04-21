package rabbit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrBrokerNacked — брокер отклонил публикацию (publisher confirms mode).
var ErrBrokerNacked = errors.New("broker nacked message")

// Publisher публикует сообщения в AMQP-брокер. Кеширует канал на каждый routing key.
type Publisher struct {
	cfg  ConnectorConfig
	conn *Connector

	// ownConn — был ли connector создан внутри Publisher (тогда его нужно Start/Stop'ать).
	ownConn bool

	channels      map[string]*channelWithMutex // routingKey -> channelWithMutex
	channelsMutex sync.Mutex
}

type channelWithMutex struct {
	ch *amqp.Channel
	m  sync.Mutex
}

// NewPublisher создаёт Publisher с собственным Connector'ом.
// Для shared-connection между Publisher и Consumer см. NewPublisherWithConnector.
func NewPublisher(cfg ConnectorConfig) *Publisher {
	p := &Publisher{
		cfg:      cfg,
		conn:     NewConnector(cfg),
		ownConn:  true,
		channels: make(map[string]*channelWithMutex),
	}
	return p
}

// NewPublisherWithConnector создаёт Publisher, использующий переданный Connector.
// Connector должен быть запущен отдельно (через Start).
func NewPublisherWithConnector(conn *Connector) *Publisher {
	return &Publisher{
		cfg:      conn.cfg,
		conn:     conn,
		ownConn:  false,
		channels: make(map[string]*channelWithMutex),
	}
}

// Start запускает вложенный Connector, если он был создан Publisher'ом.
// Если Publisher использует переданный Connector — ничего не делает.
func (p *Publisher) Start(ctx context.Context) error {
	if p.ownConn {
		return p.conn.Start(ctx)
	}
	return nil
}

// Stop останавливает вложенный Connector, если он был создан Publisher'ом.
// Перед остановкой закрывает все публикационные каналы.
func (p *Publisher) Stop(ctx context.Context) error {
	p.closeAllChannels()

	if p.ownConn {
		return p.conn.Stop(ctx)
	}
	return nil
}

// GetName возвращает человекочитаемое имя для layout.
func (p *Publisher) GetName() string {
	if p.cfg.Name != "" {
		return p.cfg.Name
	}
	return "AMQP Publisher"
}

// Publish публикует data (JSON-сериализованный) в exchange с указанным routing key.
// Если cfg.Exchange == "" — публикация идёт в default exchange, и routingKey
// используется как имя очереди.
func (p *Publisher) Publish(ctx context.Context, routingKey string, data any) error {
	return p.PublishWithHeaders(ctx, routingKey, data, nil)
}

// PublishWithHeaders — то же, что Publish, но с кастомными headers.
func (p *Publisher) PublishWithHeaders(ctx context.Context, routingKey string, data any, headers amqp.Table) error {
	chwm := p.getOrCreateChannelSlot(routingKey)

	chwm.m.Lock()
	defer chwm.m.Unlock()

	oldCh := chwm.ch
	if err := p.conn.tryGetChannel(ctx, &chwm.ch); err != nil {
		return err
	}

	// Если канал новый/обновился, и используется default exchange — декларируем очередь.
	// При кастомном exchange декларация очередей — ответственность consumer'а.
	if oldCh != chwm.ch && p.cfg.Exchange == "" {
		if _, err := chwm.ch.QueueDeclare(
			routingKey,
			p.cfg.UseDurableQueues,
			false,
			false,
			false,
			p.cfg.QueueArguments,
		); err != nil {
			return err
		}
	}

	// Если confirms включены и канал новый — переводим его в confirm mode.
	if oldCh != chwm.ch && p.cfg.PublisherConfirms {
		if err := chwm.ch.Confirm(false); err != nil {
			return err
		}
	}

	body, err := json.Marshal(data)
	if err != nil {
		return err
	}

	msgID, err := newMessageID()
	if err != nil {
		return err
	}

	if headers == nil {
		headers = amqp.Table{}
	}

	publishing := amqp.Publishing{
		ContentType:  contentTypeJson,
		Body:         body,
		MessageId:    msgID,
		Timestamp:    time.Now().UTC(),
		DeliveryMode: amqp.Persistent,
		Headers:      headers,
	}

	if p.cfg.PublisherConfirms {
		confirm, err := chwm.ch.PublishWithDeferredConfirmWithContext(
			ctx,
			p.cfg.Exchange,
			routingKey,
			false,
			false,
			publishing,
		)
		if err != nil {
			return err
		}

		ackCtx, cancel := context.WithTimeout(ctx, p.cfg.publishAckTimeout())
		defer cancel()

		acked, err := confirm.WaitContext(ackCtx)
		if err != nil {
			return err
		}
		if !acked {
			return ErrBrokerNacked
		}
		return nil
	}

	return chwm.ch.PublishWithContext(
		ctx,
		p.cfg.Exchange,
		routingKey,
		false,
		false,
		publishing,
	)
}

// getOrCreateChannelSlot возвращает слот для routing key, создавая его при отсутствии.
func (p *Publisher) getOrCreateChannelSlot(routingKey string) *channelWithMutex {
	p.channelsMutex.Lock()
	defer p.channelsMutex.Unlock()

	chwm, ok := p.channels[routingKey]
	if !ok {
		chwm = &channelWithMutex{}
		p.channels[routingKey] = chwm
	}
	return chwm
}

// closeAllChannels закрывает все кэшированные каналы.
func (p *Publisher) closeAllChannels() {
	p.channelsMutex.Lock()
	defer p.channelsMutex.Unlock()

	for _, chwm := range p.channels {
		chwm.m.Lock()
		if chwm.ch != nil && !chwm.ch.IsClosed() {
			_ = chwm.ch.Close()
		}
		chwm.ch = nil
		chwm.m.Unlock()
	}
}

// newMessageID генерирует случайный MessageID без внешних зависимостей.
// Формат: 16 hex-символов (8 байт crypto/rand).
func newMessageID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
