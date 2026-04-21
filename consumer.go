package rabbit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/timmbarton/layout/log"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// ErrConsumerAlreadyStarted возвращается при повторном Start() либо
// при AddSubscriber после Start.
var ErrConsumerAlreadyStarted = errors.New("consumer already started")

// Consumer подписывает обработчики на очереди AMQP.
type Consumer struct {
	cfg ConnectorConfig

	conn    *Connector
	ownConn bool

	errGroup errgroup.Group
	cancel   context.CancelFunc

	m           sync.Mutex
	subscribers []subscriber
	started     atomic.Bool
}

// NewConsumer создаёт Consumer с собственным Connector'ом.
func NewConsumer(cfg ConnectorConfig) *Consumer {
	return &Consumer{
		cfg:         cfg,
		conn:        NewConnector(cfg),
		ownConn:     true,
		subscribers: make([]subscriber, 0),
	}
}

// NewConsumerWithConnector создаёт Consumer, использующий переданный Connector.
func NewConsumerWithConnector(conn *Connector) *Consumer {
	return &Consumer{
		cfg:         conn.cfg,
		conn:        conn,
		ownConn:     false,
		subscribers: make([]subscriber, 0),
	}
}

// AddSubscriber регистрирует подписчика на очередь.
// queueName — имя очереди, routingKey — ключ для bind в exchange (если exchange задан).
// Должен быть вызван ДО Start. После Start возвращает ErrConsumerAlreadyStarted.
func (c *Consumer) AddSubscriber(queueName, routingKey string, handler NotificationHandler) error {
	if handler == nil {
		return errors.New("handler cant be nil")
	}
	if queueName == "" {
		return errors.New("queueName cant be empty")
	}

	if c.started.Load() {
		return ErrConsumerAlreadyStarted
	}

	c.m.Lock()
	defer c.m.Unlock()

	c.subscribers = append(c.subscribers, subscriber{
		queueName:  queueName,
		routingKey: routingKey,
		handler:    handler,
	})
	return nil
}

// Start декларирует все очереди/bind'ы и запускает потребителей в goroutines.
func (c *Consumer) Start(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return ErrConsumerAlreadyStarted
	}

	if c.ownConn {
		if err := c.conn.Start(ctx); err != nil {
			c.started.Store(false)
			return err
		}
	}

	// Декларируем очереди и bind'ы до запуска goroutines, чтобы гарантировать
	// ready-to-receive состояние.
	if err := c.setupQueues(ctx); err != nil {
		if c.ownConn {
			_ = c.conn.Stop(ctx)
		}
		c.started.Store(false)
		return err
	}

	subCtx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel

	c.m.Lock()
	subs := append([]subscriber(nil), c.subscribers...)
	c.m.Unlock()

	for _, s := range subs {
		c.runSubscriber(subCtx, s)
	}

	return nil
}

// Stop останавливает всех потребителей, дожидается их завершения
// и закрывает connection (если он собственный).
func (c *Consumer) Stop(ctx context.Context) error {
	if !c.started.Load() {
		return nil
	}

	if c.cancel != nil {
		c.cancel()
	}

	// Ждём завершения всех subscriber-goroutines с учётом stopTimeout.
	done := make(chan struct{})
	go func() {
		_ = c.errGroup.Wait()
		close(done)
	}()

	stopTimeout := c.cfg.stopTimeout()
	select {
	case <-done:
	case <-time.After(stopTimeout):
		log.Error(ctx, "consumer stop timeout: some subscribers did not finish in time",
			zap.Duration("timeout", stopTimeout))
	case <-ctx.Done():
	}

	var err error
	if c.ownConn && c.conn != nil {
		err = c.conn.Stop(ctx)
	}
	c.started.Store(false)
	return err
}

// GetName возвращает человекочитаемое имя для layout.
func (c *Consumer) GetName() string {
	if c.cfg.Name != "" {
		return c.cfg.Name
	}
	return "AMQP Consumer"
}

// setupQueues декларирует все очереди и делает bind'ы.
// Использует временный канал, закрываемый после setup.
func (c *Consumer) setupQueues(ctx context.Context) error {
	c.m.Lock()
	subs := append([]subscriber(nil), c.subscribers...)
	c.m.Unlock()

	if len(subs) == 0 {
		return nil
	}

	var ch *amqp.Channel
	if err := c.conn.tryGetChannel(ctx, &ch); err != nil {
		return err
	}
	defer func() {
		if ch != nil && !ch.IsClosed() {
			_ = ch.Close()
		}
	}()

	queueArgs := c.buildQueueArguments()

	for _, s := range subs {
		if _, err := ch.QueueDeclare(
			s.queueName,
			c.cfg.UseDurableQueues,
			false, // autoDelete
			false, // exclusive
			false, // noWait
			queueArgs,
		); err != nil {
			log.Error(ctx, "error declaring queue",
				zap.String("queue", s.queueName), zap.Error(err))
			return err
		}

		if c.cfg.Exchange != "" && s.routingKey != "" {
			if err := ch.QueueBind(
				s.queueName,
				s.routingKey,
				c.cfg.Exchange,
				false,
				nil,
			); err != nil {
				log.Error(ctx, "error binding queue",
					zap.String("queue", s.queueName),
					zap.String("routingKey", s.routingKey),
					zap.String("exchange", c.cfg.Exchange),
					zap.Error(err))
				return err
			}
		}
	}

	return nil
}

// buildQueueArguments формирует amqp.Table для QueueDeclare: пользовательские
// аргументы + DLX. Пользовательские имеют приоритет (не перезаписываются DLX).
func (c *Consumer) buildQueueArguments() amqp.Table {
	args := amqp.Table{}

	if c.cfg.DeadLetterExchange != "" {
		args["x-dead-letter-exchange"] = c.cfg.DeadLetterExchange
		if c.cfg.DeadLetterRoutingKey != "" {
			args["x-dead-letter-routing-key"] = c.cfg.DeadLetterRoutingKey
		}
	}

	// Пользовательские аргументы перекрывают DLX-ключи при конфликте.
	for k, v := range c.cfg.QueueArguments {
		args[k] = v
	}

	if len(args) == 0 {
		return nil
	}
	return args
}

// randomizeConsumerName делает уникальный consumer tag на каждый рестарт.
func randomizeConsumerName(name string) string {
	const suffixLen = 6
	maxSuffixValue := int64(math.Pow(16, suffixLen))
	format := "%s (%0" + strconv.Itoa(suffixLen) + "x)"
	return fmt.Sprintf(format, name, rand.N(maxSuffixValue))
}

// runSubscriber запускает обработку очереди в goroutine.
// При падении channel — перезапускается (consume-loop внутри).
func (c *Consumer) runSubscriber(ctx context.Context, s subscriber) {
	c.errGroup.Go(func() error {
		var ch *amqp.Channel
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			if err := c.conn.tryGetChannel(ctx, &ch); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Error(ctx, "error getting amqp channel", zap.Error(err))
				return err
			}

			prefetch := c.cfg.prefetchCount()
			if err := ch.Qos(prefetch, 0, false); err != nil {
				log.Error(ctx, "error setting qos", zap.Error(err))
			}

			messages, err := ch.Consume(
				s.queueName,
				randomizeConsumerName(c.cfg.Name),
				false, // autoAck
				false, // exclusive
				false, // noLocal
				false, // noWait
				nil,
			)
			if err != nil {
				log.Error(ctx, "error consuming messages", zap.Error(err))
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
					continue
				}
			}

			drained := c.deliverLoop(ctx, s, messages)
			if drained {
				// ctx.Done() — выходим из внешнего цикла тоже.
				return ctx.Err()
			}
			// channel closed — пройдёт на tryGetChannel, который откроет новый.
		}
	})
}

// deliverLoop читает сообщения из channel и вызывает handler.
// Возвращает true, если вышли по ctx.Done (нужно завершать goroutine).
func (c *Consumer) deliverLoop(ctx context.Context, s subscriber, messages <-chan amqp.Delivery) bool {
	for {
		select {
		case msg, ok := <-messages:
			if !ok {
				return false // channel закрыт, вернёмся на reconnect
			}
			// maxDeliveryAttempts-проверка до вызова handler'а.
			if c.cfg.MaxDeliveryAttempts > 0 {
				attempts := deliveryAttempts(msg)
				if attempts >= c.cfg.MaxDeliveryAttempts {
					log.Error(ctx, "max delivery attempts reached, rejecting to DLX",
						zap.String("queue", s.queueName),
						zap.String("messageId", msg.MessageId),
						zap.Int("attempts", attempts),
						zap.Int("max", c.cfg.MaxDeliveryAttempts),
					)
					if err := msg.Reject(false); err != nil {
						log.Error(ctx, "error rejecting message to DLX", zap.Error(err))
					}
					continue
				}
			}
			s.handler(ctx, msg)
		case <-ctx.Done():
			return true
		}
	}
}

// deliveryAttempts считает количество неудачных попыток обработки сообщения
// по x-death header (добавляется брокером при Reject(false) в очередь с DLX).
// Если header отсутствует или пуст — возвращает 0.
func deliveryAttempts(msg amqp.Delivery) int {
	raw, ok := msg.Headers["x-death"]
	if !ok {
		return 0
	}

	deaths, ok := raw.([]any)
	if !ok {
		return 0
	}

	// Сумма count по всем записям x-death даёт суммарное число rejected-событий.
	total := 0
	for _, d := range deaths {
		tbl, ok := d.(amqp.Table)
		if !ok {
			continue
		}
		cnt, ok := tbl["count"]
		if !ok {
			continue
		}
		switch v := cnt.(type) {
		case int64:
			total += int(v)
		case int32:
			total += int(v)
		case int:
			total += v
		}
	}
	return total
}
