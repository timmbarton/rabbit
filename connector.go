package rabbit

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/timmbarton/layout/log"
	"go.uber.org/zap"
)

// ErrConnectorAlreadyStarted возвращается при повторном вызове Start().
var ErrConnectorAlreadyStarted = errors.New("connector already started")

// ErrConnectorNotStarted возвращается при попытке использования до Start().
var ErrConnectorNotStarted = errors.New("connector not started")

// Connector управляет TCP-подключением к AMQP-брокеру, авто-реконнектом
// и декларацией exchange.
type Connector struct {
	cfg ConnectorConfig
	uri amqp.URI

	m    sync.RWMutex
	conn *amqp.Connection

	started atomic.Bool

	reconnectCtx    context.Context
	reconnectCancel context.CancelFunc
	reconnectDone   chan struct{}

	// Хук для тестов: подменяет функцию dial.
	// Если nil — используется amqp.Dial.
	dialFn func(uri string) (*amqp.Connection, error)
}

// NewConnector создаёт новый Connector по заданной конфигурации.
func NewConnector(cfg ConnectorConfig) *Connector {
	return &Connector{
		cfg: cfg,
		uri: cfg.getURI(),
	}
}

// Start устанавливает начальное подключение и запускает фоновый reconnect-loop.
// Повторный вызов возвращает ErrConnectorAlreadyStarted.
func (c *Connector) Start(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return ErrConnectorAlreadyStarted
	}

	c.reconnectCtx, c.reconnectCancel = context.WithCancel(context.Background())
	c.reconnectDone = make(chan struct{})

	if err := c.connectOnce(ctx); err != nil {
		c.reconnectCancel()
		close(c.reconnectDone)
		c.started.Store(false)
		return err
	}

	// Задекларировать exchange сразу после подключения, до любых publish/consume.
	if err := c.setupExchange(ctx); err != nil {
		_ = c.closeConn()
		c.reconnectCancel()
		close(c.reconnectDone)
		c.started.Store(false)
		return err
	}

	go c.reconnectLoop()
	return nil
}

// Stop останавливает reconnect-loop и закрывает подключение.
// Поддерживает повторный Start после Stop.
func (c *Connector) Stop(ctx context.Context) error {
	if !c.started.Load() {
		return nil
	}

	if c.reconnectCancel != nil {
		c.reconnectCancel()
	}
	if c.reconnectDone != nil {
		select {
		case <-c.reconnectDone:
		case <-ctx.Done():
			// Всё равно продолжаем закрывать, но возвращаем ctx.Err.
			_ = c.closeConn()
			c.started.Store(false)
			return ctx.Err()
		}
	}

	err := c.closeConn()
	c.started.Store(false)
	return err
}

// GetName возвращает человекочитаемое имя для layout.
func (c *Connector) GetName() string {
	if c.cfg.Name != "" {
		return c.cfg.Name
	}
	return "AMQP Connector"
}

// closeConn закрывает active connection. Идемпотентен.
func (c *Connector) closeConn() error {
	c.m.Lock()
	defer c.m.Unlock()

	if c.conn == nil || c.conn.IsClosed() {
		return nil
	}
	return c.conn.Close()
}

// dial выполняет подключение с учётом возможного хука.
func (c *Connector) dial() (*amqp.Connection, error) {
	if c.dialFn != nil {
		return c.dialFn(c.uri.String())
	}
	return amqp.Dial(c.uri.String())
}

// connectOnce выполняет одну серию попыток подключения с backoff.
func (c *Connector) connectOnce(ctx context.Context) error {
	c.m.Lock()
	defer c.m.Unlock()

	if c.conn != nil && !c.conn.IsClosed() {
		return nil
	}

	initialWait := c.cfg.initialReconnectWait()
	maxWait := c.cfg.maxReconnectWait()

	wait := initialWait
	var lastErr error
	for i := 0; i < c.cfg.ReconnectionAttempts; i++ {
		conn, err := c.dial()
		if err == nil {
			c.conn = conn
			return nil
		}

		lastErr = err
		log.Error(ctx, "error on amqp.Dial", zap.Error(err), zap.Int("attempt", i+1))

		if i+1 < c.cfg.ReconnectionAttempts {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait + jitter(wait)):
				wait *= 2
				if wait > maxWait {
					wait = maxWait
				}
			}
		}
	}

	if lastErr == nil {
		lastErr = errors.New("unknown amqp dial error")
	}
	log.Error(ctx, "cant connect to amqp server", zap.Error(lastErr))
	return lastErr
}

// reconnectLoop одна long-running goroutine, которая реконнектится на NotifyClose.
// Заменяет старую рекурсивную схему, которая текла goroutines.
func (c *Connector) reconnectLoop() {
	defer close(c.reconnectDone)

	for {
		c.m.RLock()
		conn := c.conn
		c.m.RUnlock()

		if conn == nil {
			// Не должно случиться, но на всякий случай.
			return
		}

		notifyClose := conn.NotifyClose(make(chan *amqp.Error, 1))

		select {
		case <-c.reconnectCtx.Done():
			return
		case closeErr, ok := <-notifyClose:
			if !ok || closeErr == nil {
				// Channel закрыт без ошибки — значит graceful Close().
				return
			}

			log.Error(c.reconnectCtx, "AMQP connection closed with error, reconnecting",
				zap.Error(closeErr))

			if err := c.connectOnce(c.reconnectCtx); err != nil {
				log.Error(c.reconnectCtx, "AMQP reconnect gave up", zap.Error(err))
				return
			}

			// После реконнекта заново декларируем exchange.
			if err := c.setupExchange(c.reconnectCtx); err != nil {
				log.Error(c.reconnectCtx, "error setting up exchange after reconnect", zap.Error(err))
				// Продолжаем цикл — при следующем NotifyClose снова попробуем.
			}
		}
	}
}

// setupExchange декларирует exchange (если он задан в cfg).
// Использует временный канал, который закрывается сразу после декларации.
func (c *Connector) setupExchange(ctx context.Context) error {
	if c.cfg.Exchange == "" {
		return nil
	}

	c.m.RLock()
	conn := c.conn
	c.m.RUnlock()

	if conn == nil || conn.IsClosed() {
		return errors.New("no active amqp connection")
	}

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = ch.Close() }()

	exType := c.cfg.resolvedExchangeType()
	if err := ch.ExchangeDeclare(
		c.cfg.Exchange,
		exType,
		c.cfg.UseDurableQueues, // durable
		false,                  // autoDelete
		false,                  // internal
		false,                  // noWait
		nil,                    // args
	); err != nil {
		log.Error(ctx, "error declaring exchange",
			zap.String("exchange", c.cfg.Exchange),
			zap.String("type", exType),
			zap.Error(err))
		return err
	}

	return nil
}

// tryGetChannel возвращает работающий AMQP channel. При необходимости переподключается
// и заново открывает канал. Используется publisher'ом и consumer'ом.
func (c *Connector) tryGetChannel(ctx context.Context, ch **amqp.Channel) error {
	if ch == nil {
		return errors.New("nil ptr for amqp channel")
	}

	c.m.RLock()
	if *ch != nil && !(*ch).IsClosed() {
		c.m.RUnlock()
		return nil
	}
	c.m.RUnlock()

	if err := c.connectOnce(ctx); err != nil {
		return err
	}

	c.m.Lock()
	defer c.m.Unlock()

	// Повторная проверка после взятия Lock.
	if *ch != nil && !(*ch).IsClosed() {
		return nil
	}

	if c.conn == nil || c.conn.IsClosed() {
		return errors.New("no active amqp connection")
	}

	initialWait := c.cfg.initialReconnectWait()
	maxWait := c.cfg.maxReconnectWait()

	wait := initialWait
	var lastErr error
	for i := 0; i < c.cfg.ReconnectionAttempts; i++ {
		newCh, err := c.conn.Channel()
		if err == nil {
			*ch = newCh
			return nil
		}

		lastErr = err
		log.Error(ctx, "error on create amqp channel", zap.Error(err), zap.Int("attempt", i+1))

		if i+1 < c.cfg.ReconnectionAttempts {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait + jitter(wait)):
				wait *= 2
				if wait > maxWait {
					wait = maxWait
				}
			}
		}
	}

	return lastErr
}

// jitter возвращает случайную добавку [0, d/2) чтобы избежать thundering herd.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(d) / 2))
}
