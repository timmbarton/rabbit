package rabbit

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/timmbarton/layout/log"
	"go.uber.org/zap"
)

// NotificationHandler — низкоуровневый обработчик AMQP-сообщения.
type NotificationHandler func(context.Context, amqp.Delivery)

// HandlerOptions — опции для NewHandler.
type HandlerOptions struct {
	// LogBody — логировать ли body сообщения на debug/error уровне.
	// По умолчанию false — логируются только метаданные (MessageId, RoutingKey, Timestamp).
	LogBody bool

	// RequeueOnError — делать ли Reject(requeue=true) при ошибке handler'а.
	// Если false — Reject(requeue=false), сообщение уходит в DLX
	// (если настроен). По умолчанию true (прежнее поведение).
	RequeueOnError bool
}

// HandlerOption — функциональная опция для NewHandler.
type HandlerOption func(*HandlerOptions)

// WithLogBody включает логирование body сообщения.
func WithLogBody(v bool) HandlerOption {
	return func(o *HandlerOptions) { o.LogBody = v }
}

// WithRequeueOnError устанавливает стратегию Reject при ошибке handler'а.
func WithRequeueOnError(v bool) HandlerOption {
	return func(o *HandlerOptions) { o.RequeueOnError = v }
}

// NewHandler оборачивает типизированный handler в NotificationHandler:
//   - JSON-decode body в *T
//   - вызов handler(ctx, *T)
//   - Ack при успехе, Reject при ошибке
//
// При ошибке unmarshal — всегда Reject(requeue=false) (битое сообщение,
// повторять бессмысленно).
func NewHandler[T any](
	handler func(context.Context, *T) error,
	opts ...HandlerOption,
) NotificationHandler {
	options := HandlerOptions{
		LogBody:        false,
		RequeueOnError: true,
	}
	for _, opt := range opts {
		opt(&options)
	}

	return func(ctx context.Context, msg amqp.Delivery) {
		logMsgMeta := func() []zap.Field {
			fields := []zap.Field{
				zap.String("messageId", msg.MessageId),
				zap.String("routingKey", msg.RoutingKey),
				zap.Time("timestamp", msg.Timestamp),
			}
			if options.LogBody {
				fields = append(fields, log.Json("msg", msg))
			}
			return fields
		}

		log.Debug(ctx, "received amqp message", logMsgMeta()...)

		n := new(T)

		if err := json.Unmarshal(msg.Body, n); err != nil {
			errFields := append(logMsgMeta(),
				zap.String("notification.type", fmt.Sprintf("%T", n)),
				zap.Error(err),
			)
			log.Error(ctx, "error on unmarshalling amqp message", errFields...)

			// Битый JSON — requeue не поможет.
			if err := msg.Reject(false); err != nil {
				log.Error(ctx, "error on reject notification", zap.Error(err))
			}
			return
		}

		if err := handler(ctx, n); err != nil {
			errFields := append(logMsgMeta(), zap.Error(err))
			log.Error(ctx, "error on handling notification", errFields...)

			if err := msg.Reject(options.RequeueOnError); err != nil {
				log.Error(ctx, "error on reject notification", zap.Error(err))
			}
			return
		}

		if err := msg.Ack(false); err != nil {
			log.Error(ctx, "error on ack amqp message", zap.Error(err))
			return
		}
	}
}

// subscriber — внутренняя структура с информацией о подписчике.
type subscriber struct {
	queueName  string
	routingKey string
	handler    NotificationHandler
}
