package scheduler

import (
	"context"
	"encoding/json"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
)

type OutboxPublisher struct {
	outboxRepo    biz.OutboxRepo
	kafkaWriter   *kafka.Writer
	interval      time.Duration
	instanceIndex int
	instanceCount int
	batchSize     int
}

// NewOutboxPublisher 建立可靠發件箱背景發送排程器 (支援批次處理與餘數分區發送)
func NewOutboxPublisher(
	outboxRepo biz.OutboxRepo,
	kafkaWriter *kafka.Writer,
	interval time.Duration,
	instanceIndex int,
	instanceCount int,
	batchSize int,
) *OutboxPublisher {
	return &OutboxPublisher{
		outboxRepo:    outboxRepo,
		kafkaWriter:   kafkaWriter,
		interval:      interval,
		instanceIndex: instanceIndex,
		instanceCount: instanceCount,
		batchSize:     batchSize,
	}
}

// Start 啟動背景發送排程
func (p *OutboxPublisher) Start(ctx context.Context) {
	zap.L().Info("OutboxPublisher background worker successfully started...",
		zap.Int("instanceIndex", p.instanceIndex),
		zap.Int("instanceCount", p.instanceCount),
		zap.Int("batchSize", p.batchSize),
	)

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
	// 1. 撈取分區 pending 事件（批次撈取）
	events, err := p.outboxRepo.GetPendingEventsSharded(ctx, p.instanceIndex, p.instanceCount, p.batchSize)
	if err != nil {
		zap.L().Error("[OutboxPublisher] failed to query pending sharded events", zap.Error(err))
		return
	}

	if len(events) == 0 {
		return
	}

	zap.L().Info("[OutboxPublisher] 掃描到分區發件箱事件，開始批次處理...",
		zap.Int("count", len(events)),
		zap.Int("instanceIndex", p.instanceIndex),
	)

	// 2. 構建批次 Kafka 訊息
	msgs := make([]kafka.Message, 0, len(events))
	ids := make([]string, len(events))

	for i, ev := range events {
		ids[i] = ev.ID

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

		msgs = append(msgs, kafka.Message{
			Topic:   ev.Topic,
			Key:     []byte(ev.MessageKey),
			Value:   []byte(ev.Payload),
			Headers: headers,
		})
	}

	// 3. 管道化（Pipelining）批次發送至 Kafka
	err = p.kafkaWriter.WriteMessages(ctx, msgs...)
	if err != nil {
		zap.L().Error("[OutboxPublisher] failed to publish batch to Kafka, trigger batch retry", zap.Error(err))
		// 批次投遞失敗：批次遞增重試次數 (當 retry_count >= 3 自動標記為 FAILED)
		if updateErr := p.outboxRepo.BulkUpdateStatus(ctx, ids, "PENDING", err.Error()); updateErr != nil {
			zap.L().Error("[OutboxPublisher] failed to bulk update outbox status for failure", zap.Error(updateErr))
		}
		telemetry.OutboxProcessedTotal.WithLabelValues("failure").Add(float64(len(events)))
		return
	}

	// 4. 批次更新為已處理 PROCESSED
	if updateErr := p.outboxRepo.BulkUpdateStatus(ctx, ids, "PROCESSED", ""); updateErr != nil {
		zap.L().Error("[OutboxPublisher] failed to bulk update outbox status for success", zap.Error(updateErr))
	} else {
		zap.L().Info("[OutboxPublisher] batch events successfully published to Kafka", zap.Int("count", len(events)))
	}
	telemetry.OutboxProcessedTotal.WithLabelValues("success").Add(float64(len(events)))
}
