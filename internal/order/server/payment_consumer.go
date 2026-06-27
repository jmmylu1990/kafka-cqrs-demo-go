package server

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	orderService "github.com/vanliou/kafka-cqrs-demo-go/internal/order/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type PaymentEventConsumer struct {
	reader   *kafka.Reader
	orderSvc *orderService.OrderService
	db       *gorm.DB
}

// NewPaymentEventConsumer 建立付款事件消費者
func NewPaymentEventConsumer(
	reader *kafka.Reader,
	orderSvc *orderService.OrderService,
	database *gorm.DB,
) *PaymentEventConsumer {
	return &PaymentEventConsumer{
		reader:   reader,
		orderSvc: orderSvc,
		db:       database,
	}
}

// Start 啟動背景消費監聽
func (c *PaymentEventConsumer) Start(ctx context.Context) {
	zap.L().Info("PaymentEventConsumer successfully started listening to Kafka...")

	for {
		select {
		case <-ctx.Done():
			zap.L().Info("PaymentEventConsumer stopping due to context cancellation...")
			return
		default:
			msg, err := c.reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				zap.L().Error("failed to fetch message from Kafka (payment)", zap.Error(err))
				time.Sleep(time.Second)
				continue
			}

			func(msg kafka.Message) {
				var traceparent string
				for _, h := range msg.Headers {
					if h.Key == "traceparent" {
						traceparent = string(h.Value)
						break
					}
				}

				var event biz.PaymentSuccessEvent
				if err := json.Unmarshal(msg.Value, &event); err != nil {
					zap.L().Error("failed to unmarshal payment success event, sending to DLQ", zap.Error(err))
					dlqMsg := &db.DlqMessage{
						ID:             string(msg.Key),
						MessageContent: string(msg.Value),
						Topic:          msg.Topic,
						ErrorMessage:   fmt.Sprintf("JSON unmarshal error: %v", err),
						Status:         "PENDING",
						CreateTime:     time.Now(),
					}
					if dlqMsg.ID == "" {
						dlqMsg.ID = fmt.Sprintf("err-pay-%d", time.Now().UnixNano())
					}
					if dbErr := c.db.Create(dlqMsg).Error; dbErr != nil {
						zap.L().Error("failed to write parse-error message to DLQ table (payment)", zap.Error(dbErr))
					}
					_ = c.reader.CommitMessages(ctx, msg)
					return
				}

				if traceparent == "" {
					traceparent = event.Traceparent
				}

				// 提取並延續分散式追蹤上下文
				spanCtx := telemetry.ExtractTraceparent(ctx, traceparent)
				tracer := otel.GetTracerProvider().Tracer("order-service")
				spanCtx, span := tracer.Start(spanCtx, "kafka.consume.payment-events", trace.WithSpanKind(trace.SpanKindConsumer))
				defer span.End()

				zap.L().Info("received payment success event from Kafka",
					zap.String("key", string(msg.Key)),
					zap.Int("partition", msg.Partition),
					zap.String("orderId", event.OrderID),
				)

				// 執行異步落庫與庫存核銷事務 (具備 3 次重試與指數退避)
				var processErr error
				maxRetries := 3
				for i := 1; i <= maxRetries; i++ {
					processErr = c.orderSvc.ProcessPaymentSuccess(spanCtx, &event)
					if processErr == nil {
						break
					}
					zap.L().Warn("failed to process payment success event asynchronously, retrying...",
						zap.String("orderId", event.OrderID),
						zap.Int("attempt", i),
						zap.Error(processErr),
					)
					time.Sleep(time.Duration(i) * 300 * time.Millisecond)
				}

				if processErr != nil {
					zap.L().Error("failed to process payment success event after max retries, sending to DLQ",
						zap.String("orderId", event.OrderID),
						zap.Error(processErr),
					)
					dlqMsg := &db.DlqMessage{
						ID:             "pay-" + event.OrderID,
						MessageContent: string(msg.Value),
						Topic:          msg.Topic,
						ErrorMessage:   processErr.Error(),
						Status:         "PENDING",
						CreateTime:     time.Now(),
					}
					if dbErr := c.db.Create(dlqMsg).Error; dbErr != nil {
						zap.L().Error("failed to write process-error message to DLQ table (payment)", zap.Error(dbErr))
					}
					_ = c.reader.CommitMessages(ctx, msg)
					return
				}

				if err := c.reader.CommitMessages(ctx, msg); err != nil {
					zap.L().Error("failed to commit message offset to Kafka (payment)", zap.Error(err))
				} else {
					zap.L().Info("successfully processed and committed payment success event", zap.String("orderId", event.OrderID))
				}
			}(msg)
		}
	}
}

// Close 關閉 Reader 釋放資源
func (c *PaymentEventConsumer) Close() error {
	return c.reader.Close()
}
