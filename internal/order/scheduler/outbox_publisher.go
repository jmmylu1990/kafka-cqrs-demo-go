package scheduler

import (
	"context"
	"encoding/json"
	"time"

	"github.com/go-redsync/redsync/v4"
	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
)

type OutboxPublisher struct {
	outboxRepo  biz.OutboxRepo
	kafkaWriter *kafka.Writer
	rs          *redsync.Redsync
	interval    time.Duration
}

// NewOutboxPublisher 建立可靠發件箱背景發送排程器
func NewOutboxPublisher(
	outboxRepo biz.OutboxRepo,
	kafkaWriter *kafka.Writer,
	rs *redsync.Redsync,
	interval time.Duration,
) *OutboxPublisher {
	return &OutboxPublisher{
		outboxRepo:  outboxRepo,
		kafkaWriter: kafkaWriter,
		rs:          rs,
		interval:    interval,
	}
}

// Start 啟動背景發送排程
func (p *OutboxPublisher) Start(ctx context.Context) {
	zap.L().Info("OutboxPublisher background worker successfully started...")

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			zap.L().Info("OutboxPublisher stopping due to context cancellation...")
			return
		case <-ticker.C:
			p.publishPendingEvents(ctx)
		}
	}
}

func (p *OutboxPublisher) publishPendingEvents(ctx context.Context) {
	// 1. 搶佔分散式鎖以防多台伺服器部署時重複發送事件
	lockKey := "lock:scheduler:outbox"
	mutex := p.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
	if err := mutex.LockContext(ctx); err != nil {
		// 搶鎖失敗，表示別的節點正在發送，直接跳過本輪
		return
	}
	defer func() {
		_, _ = mutex.UnlockContext(ctx)
	}()

	// 2. 撈取 pending 事件（批次撈取 20 條）
	events, err := p.outboxRepo.GetPendingEvents(ctx, 20)
	if err != nil {
		zap.L().Error("[OutboxPublisher] failed to query pending events", zap.Error(err))
		return
	}

	if len(events) == 0 {
		return
	}

	zap.L().Info("[OutboxPublisher] 搶鎖成功，開始處理發件箱事件...", zap.Int("count", len(events)))

	// 3. 逐條發送至 Kafka 並更新狀態
	for _, ev := range events {
		var headers []kafka.Header
		var eventMap map[string]interface{}
		if err := json.Unmarshal([]byte(ev.Payload), &eventMap); err == nil {
			if tp, ok := eventMap["traceparent"].(string); ok && tp != "" {
				headers = append(headers, kafka.Header{
					Key:   "traceparent",
					Value: []byte(tp),
				})
			}
		}

		msg := kafka.Message{
			Topic:   ev.Topic,
			Key:     []byte(ev.MessageKey),
			Value:   []byte(ev.Payload),
			Headers: headers,
		}

		// 發送訊息
		err := p.kafkaWriter.WriteMessages(ctx, msg)
		ev.UpdateTime = time.Now()

		if err != nil {
			ev.RetryCount++
			ev.ErrorMessage = err.Error()
			if ev.RetryCount >= 3 {
				ev.Status = "FAILED"
				zap.L().Error("[OutboxPublisher] event failed permanently after 3 retries",
					zap.String("id", ev.ID), zap.Error(err),
				)
			} else {
				zap.L().Warn("[OutboxPublisher] failed to publish event, will retry",
					zap.String("id", ev.ID), zap.Int("retryCount", ev.RetryCount), zap.Error(err),
				)
			}
		} else {
			// 發送成功
			ev.Status = "PROCESSED"
			ev.ErrorMessage = ""
			zap.L().Info("[OutboxPublisher] event successfully published to Kafka", zap.String("id", ev.ID))
		}

		// 將結果更新回資料庫
		if updateErr := p.outboxRepo.Update(ctx, ev); updateErr != nil {
			zap.L().Error("[OutboxPublisher] failed to update event status in DB",
				zap.String("id", ev.ID), zap.Error(updateErr),
			)
		}
	}
}
