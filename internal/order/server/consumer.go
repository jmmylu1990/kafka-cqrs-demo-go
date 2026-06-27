package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/controller"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type OrderEventConsumer struct {
	reader      *kafka.Reader
	orderRepo   biz.OrderRepo
	productRepo biz.ProductRepo
	db          *gorm.DB
	redisClient *redis.Client
}

// NewOrderEventConsumer 建立訂單事件消費者
func NewOrderEventConsumer(
	reader *kafka.Reader,
	orderRepo biz.OrderRepo,
	productRepo biz.ProductRepo,
	database *gorm.DB,
	redisClient *redis.Client,
) *OrderEventConsumer {
	return &OrderEventConsumer{
		reader:      reader,
		orderRepo:   orderRepo,
		productRepo: productRepo,
		db:          database,
		redisClient: redisClient,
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

			// 以匿名函式處理每條訊息，確保 defer span.End() 能在每次迴圈結束時正確釋放
			func(msg kafka.Message) {
				var traceparent string
				for _, h := range msg.Headers {
					if h.Key == "traceparent" {
						traceparent = string(h.Value)
						break
					}
				}

				var event biz.OrderCreatedEvent
				if err := json.Unmarshal(msg.Value, &event); err != nil {
					zap.L().Error("failed to unmarshal order created event, sending to DLQ", zap.Error(err))
					// 格式解析錯誤直接送 DLQ (不需要重試，因為內容格式錯了重試也沒用)
					dlqMsg := &db.DlqMessage{
						ID:             string(msg.Key),
						MessageContent: string(msg.Value),
						Topic:          msg.Topic,
						ErrorMessage:   fmt.Sprintf("JSON unmarshal error: %v", err),
						Status:         "PENDING",
						CreateTime:     time.Now(),
					}
					if dlqMsg.ID == "" {
						dlqMsg.ID = fmt.Sprintf("err-%d", time.Now().UnixNano())
					}
					if dbErr := c.db.Create(dlqMsg).Error; dbErr != nil {
						zap.L().Error("failed to write parse-error message to DLQ table", zap.Error(dbErr))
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
				spanCtx, span := tracer.Start(spanCtx, "kafka.consume.order-events", trace.WithSpanKind(trace.SpanKindConsumer))
				defer span.End()

				zap.L().Info("received order event from Kafka",
					zap.String("key", string(msg.Key)),
					zap.Int("partition", msg.Partition),
					zap.String("orderId", event.OrderID),
				)

				// 執行異步落庫事務：庫存預留與訂單紀錄寫入 (具備 3 次重試與指數退避)
				var processErr error
				maxRetries := 3
				for i := 1; i <= maxRetries; i++ {
					processErr = c.processEvent(spanCtx, &event)
					if processErr == nil {
						break
					}
					zap.L().Warn("failed to process order event asynchronously, retrying...",
						zap.String("orderId", event.OrderID),
						zap.Int("attempt", i),
						zap.Error(processErr),
					)
					time.Sleep(time.Duration(i) * 300 * time.Millisecond) // 指數退避延遲
				}

				if processErr != nil {
					zap.L().Error("failed to process order event after max retries, sending to DLQ",
						zap.String("orderId", event.OrderID),
						zap.Error(processErr),
					)
					// 寫入死信表 t_dlq_message
					dlqMsg := &db.DlqMessage{
						ID:             event.OrderID,
						MessageContent: string(msg.Value),
						Topic:          msg.Topic,
						ErrorMessage:   processErr.Error(),
						Status:         "PENDING",
						CreateTime:     time.Now(),
					}
					if dlqMsg.ID == "" {
						dlqMsg.ID = string(msg.Key)
					}
					if dlqMsg.ID == "" {
						dlqMsg.ID = fmt.Sprintf("err-process-%d", time.Now().UnixNano())
					}
					if dbErr := c.db.Create(dlqMsg).Error; dbErr != nil {
						zap.L().Error("failed to write process-error message to DLQ table", zap.Error(dbErr))
					}
					// 即使寫入死信失敗，也必須 commit 以免阻塞分區
					_ = c.reader.CommitMessages(ctx, msg)
					return
				}

				// 成功處理後，手動 Commit message offset (At-Least-Once 保證)
				if err := c.reader.CommitMessages(ctx, msg); err != nil {
					zap.L().Error("failed to commit message offset to Kafka", zap.Error(err))
				} else {
					zap.L().Info("successfully processed and committed order event", zap.String("orderId", event.OrderID))
				}
			}(msg)
		}
	}
}

func (c *OrderEventConsumer) Close() error {
	return c.reader.Close()
}

func (c *OrderEventConsumer) processEvent(ctx context.Context, event *biz.OrderCreatedEvent) error {
	redisKey := "processed:order:" + event.OrderID

	// 1. 嘗試搶佔處理權 (NX = Not Exist, EX = Expire 30s)
	success, err := c.redisClient.SetNX(ctx, redisKey, "processing", 30*time.Second).Result()
	if err != nil {
		zap.L().Warn("[Consumer-Deduplicate] failed to access redis, fallback to DB direct query", zap.Error(err))
		// Redis 異常時，降級為直接查詢 DB 進行冪等檢查
		_, errDB := c.orderRepo.FindByID(ctx, event.OrderID)
		if errDB == nil {
			zap.L().Info("[Consumer-Deduplicate] DB 查詢訂單已存在，直接跳過", zap.String("orderId", event.OrderID))
			return nil
		}
	} else if !success {
		// Key 已存在，獲取當前狀態
		status, err := c.redisClient.Get(ctx, redisKey).Result()
		if err == nil && status == "processed" {
			zap.L().Info("[Consumer-Deduplicate] 檢測到重複消費事件，訂單已落庫，直接跳過", zap.String("orderId", event.OrderID))
			return nil
		}
		return fmt.Errorf("order is being processed concurrently by another worker")
	}

	// 確保失敗時清理 Redis Key，讓重試機制能再次嘗試
	var processSuccess bool
	defer func() {
		if !processSuccess {
			c.redisClient.Del(ctx, redisKey)
		}
	}()

	// 2. 模擬 DLQ 失敗 (當開啟 MockDLQFail 且商品為 PROD-DLQ-TEST 時)
	if controller.MockDLQFail && event.ProductID == "PROD-DLQ-TEST" {
		return fmt.Errorf("mock database deadlock error (DLQ test)")
	}

	// 3. 在 MySQL 中執行可用庫存與預留庫存的原子更新
	if err := c.productRepo.ReserveStockSync(ctx, event.ProductID, event.Quantity, event.OrderID); err != nil {
		if strings.Contains(err.Error(), "Duplicate entry") || strings.Contains(err.Error(), "1062") {
			// DB 已經處理過此預留 (冪等防護)
			c.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
			processSuccess = true
			return nil
		}
		return err
	}

	// 4. 在 MySQL 中建立實體訂單紀錄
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
		// 如果訂單已存在 (防止與 ReserveStockSync 發生時間差或資料不一致)
		if strings.Contains(err.Error(), "Duplicate entry") || strings.Contains(err.Error(), "1062") {
			c.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
			processSuccess = true
			return nil
		}
		// 訂單寫入失敗，必須回滾資料庫的庫存狀態，以維持資料庫端的一致性
		_ = c.productRepo.ReleaseStockSync(ctx, event.ProductID, event.Quantity, event.OrderID)
		return err
	}

	// 5. 落庫全部成功，更新狀態為 processed 並延長 TTL 至 24 小時
	c.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
	processSuccess = true
	return nil
}
