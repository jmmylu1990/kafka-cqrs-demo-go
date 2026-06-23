package server

import (
	"context"
	"encoding/json"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
)

type OrderEventConsumer struct {
	reader      *kafka.Reader
	orderRepo   biz.OrderRepo
	productRepo biz.ProductRepo
}

// NewOrderEventConsumer 建立訂單事件消費者
func NewOrderEventConsumer(
	reader *kafka.Reader,
	orderRepo biz.OrderRepo,
	productRepo biz.ProductRepo,
) *OrderEventConsumer {
	return &OrderEventConsumer{
		reader:      reader,
		orderRepo:   orderRepo,
		productRepo: productRepo,
	}
}

// Start 啟動背景消費監聽
func (c *OrderEventConsumer) Start(ctx context.Context) {
	zap.L().Info("OrderEventConsumer successfully started listening to Kafka...")

	for {
		select {
		case <-ctx.Done():
			zap.L().Info("OrderEventConsumer stopping due to context cancellation...")
			return
		default:
			// FetchMessage 是阻塞的，但它支援傳入 ctx 進行超時或取消
			msg, err := c.reader.FetchMessage(ctx)
			if err != nil {
				// 如果是 context 取消造成的錯誤，不印 error log
				if ctx.Err() != nil {
					return
				}
				zap.L().Error("failed to fetch message from Kafka", zap.Error(err))
				time.Sleep(time.Second) // 避免頻繁錯誤導致 CPU 飆高
				continue
			}

			zap.L().Info("received order event from Kafka", zap.String("key", string(msg.Key)), zap.Int("partition", msg.Partition))

			var event biz.OrderCreatedEvent
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				zap.L().Error("failed to unmarshal order created event", zap.Error(err))
				// 在當前 Commit 先 Commit 掉錯誤訊息以防死鎖，後續 Commit 12 會改由 DLQ 收集
				_ = c.reader.CommitMessages(ctx, msg)
				continue
			}

			// 執行異步落庫事務：庫存預留與訂單紀錄寫入
			if err := c.processEvent(ctx, &event); err != nil {
				zap.L().Error("failed to process order created event asynchronously", zap.String("orderId", event.OrderID), zap.Error(err))
				// 異步落庫失敗：在此 Commit 先直接 commit，日誌報警。後續將引入可靠的重試與 DLQ 策略
				_ = c.reader.CommitMessages(ctx, msg)
				continue
			}

			// 成功處理後，手動 Commit message offset (At-Least-Once 保證)
			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				zap.L().Error("failed to commit message offset to Kafka", zap.Error(err))
			} else {
				zap.L().Info("successfully processed and committed order event", zap.String("orderId", event.OrderID))
			}
		}
	}
}

func (c *OrderEventConsumer) Close() error {
	return c.reader.Close()
}

func (c *OrderEventConsumer) processEvent(ctx context.Context, event *biz.OrderCreatedEvent) error {
	// 1. 在 MySQL 中執行可用庫存與預留庫存的原子更新
	if err := c.productRepo.ReserveStockSync(ctx, event.ProductID, event.Quantity, event.OrderID); err != nil {
		return err
	}

	// 2. 在 MySQL 中建立實體訂單紀錄
	order := &db.Order{
		OrderID:    event.OrderID,
		ProductID:  event.ProductID,
		Quantity:   event.Quantity,
		Price:      event.Price,
		Status:     "PENDING_PAYMENT",
		CreateTime: event.Timestamp,
		UserID:     event.UserID,
	}

	if err := c.orderRepo.Create(ctx, order); err != nil {
		// 訂單寫入失敗，必須回滾資料庫的庫存狀態，以維持資料庫端的一致性
		_ = c.productRepo.ReleaseStockSync(ctx, event.ProductID, event.Quantity, event.OrderID)
		return err
	}

	return nil
}
