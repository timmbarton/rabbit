# rabbit

Тонкая обёртка над [`rabbitmq/amqp091-go`](https://github.com/rabbitmq/amqp091-go) с lifecycle-интерфейсом [`timmbarton/layout`](https://github.com/timmbarton/layout).

Фокус:

- автоматический reconnect с exponential backoff + jitter;
- декларирование exchange/queue/bind на старте;
- QoS prefetch, DLX, publisher confirms;
- типизированные handler'ы через generics;
- без внешних зависимостей помимо `amqp091-go`, `layout` и `zap`.

## Установка

```sh
go get github.com/timmbarton/rabbit/v2
```

Требования: Go 1.24+, RabbitMQ 3.11+ или LavinMQ.

## Quick start

```go
package main

import (
    "context"
    "log"

    "github.com/timmbarton/rabbit/v2"
)

type OrderCreated struct {
    OrderID int64  `json:"order_id"`
    Email   string `json:"email"`
}

func main() {
    cfg := rabbit.ConnectorConfig{
        Name:                 "orders-service",
        ReconnectionAttempts: 10,
        URI: rabbit.URIConfig{
            Host:     "localhost",
            Port:     5672,
            Username: "guest",
            Password: "guest",
            Vhost:    "/",
        },
        UseDurableQueues: true,
    }

    ctx := context.Background()

    // Publisher
    pub := rabbit.NewPublisher(cfg)
    if err := pub.Start(ctx); err != nil {
        log.Fatal(err)
    }
    defer pub.Stop(ctx)

    _ = pub.Publish(ctx, "orders.created", OrderCreated{OrderID: 1, Email: "a@b.c"})

    // Consumer
    cons := rabbit.NewConsumer(cfg)
    _ = cons.AddSubscriber(
        "orders.created", // queue name
        "",               // routing key (пусто — default exchange)
        rabbit.NewHandler(func(ctx context.Context, o *OrderCreated) error {
            log.Printf("got order %d for %s", o.OrderID, o.Email)
            return nil
        }),
    )
    if err := cons.Start(ctx); err != nil {
        log.Fatal(err)
    }
    defer cons.Stop(ctx)

    select {} // block
}
```

## Конфигурация

```go
type ConnectorConfig struct {
    Name                 string // человекочитаемое имя (для layout/логов)
    ReconnectionAttempts int    // сколько раз пытаться подключиться
    InitialReconnectWait int    // начальный backoff, мс (default 500)
    MaxReconnectWait     int    // максимальный backoff, мс (default 30000)

    UseTLS bool                 // форсировать amqps://
    URI    URIConfig

    Exchange     string         // если пусто — default exchange
    ExchangeType ExchangeType   // direct / topic / fanout / headers; default direct

    UseDurableQueues bool       // durable-флаг для exchange и очередей

    Prefetch       int          // QoS prefetch; default 100
    QueueArguments amqp.Table   // доп. аргументы для QueueDeclare

    DeadLetterExchange   string // x-dead-letter-exchange
    DeadLetterRoutingKey string // x-dead-letter-routing-key
    MaxDeliveryAttempts  int    // 0 = disabled; иначе reject(false) после N попыток

    PublisherConfirms bool          // включить publisher confirms
    PublishAckTimeout time.Duration // default 5s

    StopTimeout time.Duration       // default 10s
}

type URIConfig struct {
    Host, Username, Password, Vhost string
    Port                             int

    // TLS (опционально)
    CertFile, CACertFile, KeyFile, ServerName string
}
```

### TLS

TLS-схема (`amqps://`) включается автоматически при любом из условий:

- `UseTLS: true`
- `URI.Port == 5671`
- задан `URI.CertFile` или `URI.CACertFile`

```go
cfg := rabbit.ConnectorConfig{
    UseTLS: true,
    URI: rabbit.URIConfig{
        Host:       "broker.example.com",
        Port:       5671,
        Username:   "svc",
        Password:   "***",
        Vhost:      "/",
        CACertFile: "/etc/ssl/certs/lavinmq-ca.pem",
        ServerName: "broker.example.com",
    },
}
```

### Reconnect

- При разрыве соединения библиотека сама переподключается экспоненциальным backoff'ом с jitter.
- Backoff стартует с `InitialReconnectWait`, удваивается до `MaxReconnectWait`.
- После реконнекта exchange и все подписки восстанавливаются автоматически.

## Exchange и routing key

### Default exchange (простой вариант)

Если `cfg.Exchange == ""`, используется default exchange — routing key равен имени очереди. Publisher автоматически декларирует очередь при первой публикации.

```go
cfg.Exchange = "" // default exchange

_ = pub.Publish(ctx, "tasks", payload) // routing key = имя очереди "tasks"

_ = cons.AddSubscriber("tasks", "", handler)
```

### Topic exchange

Для pub/sub с pattern matching:

```go
cfg := rabbit.ConnectorConfig{
    // ...
    Exchange:     "events",
    ExchangeType: rabbit.ExchangeTypeTopic,
}

// publisher публикует в exchange с routing key
_ = pub.Publish(ctx, "user.signup.email", payload)
_ = pub.Publish(ctx, "user.signup.sms", payload)

// consumer подписывается на pattern
_ = cons.AddSubscriber("q.user-signups", "user.signup.*", handler)
```

Exchange декларируется автоматически на `Connector.Start`. Очереди декларируются и биндятся на `Consumer.Start`.

## Publisher

### Базовая публикация

```go
_ = pub.Publish(ctx, "orders.created", order)
```

`Publish` сериализует `order` в JSON и отправляет с:

- `ContentType: application/json`
- `DeliveryMode: persistent` (2)
- `MessageId` — случайный 16-hex ID
- `Timestamp` — текущее UTC-время

### Кастомные headers

```go
import amqp "github.com/rabbitmq/amqp091-go"

_ = pub.PublishWithHeaders(ctx, "orders.created", order, amqp.Table{
    "correlation_id": corrID,
    "trace_id":       traceID,
})
```

### Publisher confirms

Гарантированная доставка до брокера:

```go
cfg := rabbit.ConnectorConfig{
    // ...
    PublisherConfirms: true,
    PublishAckTimeout: 3 * time.Second,
}

pub := rabbit.NewPublisher(cfg)
_ = pub.Start(ctx)

if err := pub.Publish(ctx, "orders.created", order); err != nil {
    if errors.Is(err, rabbit.ErrBrokerNacked) {
        // брокер отклонил сообщение
    }
    // либо таймаут ожидания ack, либо сетевая ошибка
}
```

## Consumer

### Регистрация подписчиков

```go
cons := rabbit.NewConsumer(cfg)

// Обязательно ДО Start:
err := cons.AddSubscriber("q.orders", "orders.*",
    rabbit.NewHandler(func(ctx context.Context, o *Order) error {
        return processOrder(ctx, o)
    }),
)

// AddSubscriber после Start вернёт ErrConsumerAlreadyStarted:
_ = cons.Start(ctx)
if err := cons.AddSubscriber("q.late", "late", h); err == rabbit.ErrConsumerAlreadyStarted {
    // ...
}
```

### NewHandler[T]

Оборачивает типизированный обработчик:

- JSON-decode `msg.Body` → `*T`
- вызов `handler(ctx, *T)`
- `Ack` при успехе
- `Reject(requeue=true)` при ошибке handler'а (настраивается)
- `Reject(requeue=false)` при ошибке unmarshal (битый JSON не имеет смысла повторять)

```go
handler := rabbit.NewHandler(
    func(ctx context.Context, o *Order) error {
        return processOrder(ctx, o)
    },
    rabbit.WithLogBody(false),     // не логировать body (default)
    rabbit.WithRequeueOnError(false), // при ошибке reject(false) — в DLX
)
```

#### Опции

| Опция                             | Default | Назначение                                                              |
| --------------------------------- | ------- | ----------------------------------------------------------------------- |
| `WithLogBody(bool)`               | `false` | Логировать ли body в debug/error (полезно в dev, выключать в prod).     |
| `WithRequeueOnError(bool)`        | `true`  | `Reject(requeue)` при ошибке handler'а. `false` → сообщение уйдёт в DLX. |

## Dead Letter Exchange

Защита от бесконечного requeue проблемного сообщения:

```go
cfg := rabbit.ConnectorConfig{
    // ...
    DeadLetterExchange:   "events.dlx",
    DeadLetterRoutingKey: "dlq",
    MaxDeliveryAttempts:  5, // после 5 неудачных попыток → в DLX
}
```

Как это работает:

1. Библиотека декларирует очередь с `x-dead-letter-exchange` (и опционально `x-dead-letter-routing-key`).
2. Перед каждым вызовом handler'а библиотека читает заголовок `x-death` (его автоматически добавляет брокер при `Reject(false)`) и считает суммарное число попыток.
3. Если попыток `>= MaxDeliveryAttempts` → `Reject(false)` → сообщение уходит в DLX без вызова handler'а.

> **Важно:** для работы счётчика сообщение должно хотя бы раз побывать в DLX-цикле. То есть стратегия — `WithRequeueOnError(false)` или ручной `Reject(false)` внутри handler'а, чтобы брокер добавлял `x-death` counter.

Пример DLX-setup:

```go
// Основная очередь — с ссылкой на DLX
cfg := rabbit.ConnectorConfig{
    // ...
    Exchange:             "events",
    ExchangeType:         rabbit.ExchangeTypeTopic,
    DeadLetterExchange:   "events.dlx",
    MaxDeliveryAttempts:  3,
}

// DLX-exchange и dlq-очередь должны быть задекларированы отдельно —
// например, через второй Connector/Consumer с Exchange = "events.dlx".
```

## QoS / Prefetch

По умолчанию — 100. Применяется на каждый channel после реконнекта:

```go
cfg.Prefetch = 50 // в любой момент времени consumer обрабатывает не более 50 сообщений
```

## QueueArguments

Передайте любые дополнительные arguments для `QueueDeclare`:

```go
import amqp "github.com/rabbitmq/amqp091-go"

cfg.QueueArguments = amqp.Table{
    "x-max-length":      int64(10000),
    "x-message-ttl":     int64(60000), // 1 минута
    "x-max-priority":    byte(10),
}
```

Пользовательские аргументы имеют приоритет над DLX-аргументами при конфликте ключей.

## Shared connection

По умолчанию `NewPublisher(cfg)` и `NewConsumer(cfg)` создают **два независимых TCP-подключения**. Для сервисов, которые и публикуют, и подписываются, RabbitMQ рекомендует одно подключение на процесс. Используйте:

```go
conn := rabbit.NewConnector(cfg)
pub  := rabbit.NewPublisherWithConnector(conn)
cons := rabbit.NewConsumerWithConnector(conn)

// Жизненный цикл управляется снаружи:
_ = conn.Start(ctx)
_ = cons.Start(ctx) // pub.Start / cons.Start на shared conn — no-op

// ...

_ = cons.Stop(ctx)
_ = pub.Stop(ctx)
_ = conn.Stop(ctx)
```

## Интеграция с `timmbarton/layout`

Все три компонента реализуют интерфейс `Start(ctx) error / Stop(ctx) error / GetName() string`:

```go
import "github.com/timmbarton/layout"

app := layout.New().
    Add(conn).
    Add(pub).
    Add(cons)

_ = app.Run(ctx)
```

## Ошибки

| Ошибка                          | Когда                                              |
| ------------------------------- | -------------------------------------------------- |
| `ErrConnectorAlreadyStarted`    | Повторный `Connector.Start`.                       |
| `ErrConsumerAlreadyStarted`     | Повторный `Consumer.Start` или `AddSubscriber` после Start. |
| `ErrBrokerNacked`               | Publisher confirms: брокер отклонил сообщение.      |

## Тесты

```sh
go test ./...
go test -race ./...
go test -cover ./...
```

Юнит-тесты покрывают:

- URI scheme switching (amqp / amqps)
- reconnect backoff с jitter, respect ctx cancellation
- DLX counter (`x-death` header) для разных форматов
- `QueueArguments` merge с DLX
- `NewHandler[T]`: ack/reject/unmarshal error, опции
- Consumer lifecycle: AddSubscriber до/после Start
- Publisher: channel caching per routing key, MessageID uniqueness

Без внешних зависимостей — только stdlib + `amqp091-go` для типов.

## Breaking changes с v1

Если мигрируете с предыдущей версии:

| Было                                              | Стало                                              |
| ------------------------------------------------- | -------------------------------------------------- |
| `Publish(ctx, queueName, data)`                   | `Publish(ctx, routingKey, data)` (семантика)       |
| `AddSubscriber(queueName, handler)`               | `AddSubscriber(queueName, routingKey, handler) error` |
| `ConnectorConfig.URI` — inline struct             | `URIConfig` — именованный тип                      |
| `NewHandler[T](fn)`                               | `NewHandler[T](fn, ...HandlerOption)`              |
| Start возвращает только dial-ошибку               | Может вернуть `ErrConnectorAlreadyStarted`         |

Все остальные поля `ConnectorConfig` добавлены с дефолтами, старый код продолжит работать при минимальных правках.

## Лицензия

MIT — см. [LICENSE](LICENSE).
