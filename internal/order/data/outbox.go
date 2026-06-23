package data

import (
	"context"
	"fmt"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"gorm.io/gorm"
)

type outboxRepoImpl struct {
	db *gorm.DB
}

// NewOutboxRepo 建立 Outbox Repository 實作
func NewOutboxRepo(database *gorm.DB) biz.OutboxRepo {
	return &outboxRepoImpl{db: database}
}

// Save 將發件箱紀錄寫入 MySQL
func (r *outboxRepoImpl) Save(ctx context.Context, outbox *db.Outbox) error {
	if err := r.db.WithContext(ctx).Create(outbox).Error; err != nil {
		return fmt.Errorf("failed to save outbox event: %w", err)
	}
	return nil
}

// GetPendingEvents 查詢 PENDING 且重試次數少於 3 次的事件，以時間順序排序
func (r *outboxRepoImpl) GetPendingEvents(ctx context.Context, limit int) ([]*db.Outbox, error) {
	var events []*db.Outbox
	err := r.db.WithContext(ctx).
		Where("status = ? AND retry_count < ?", "PENDING", 3).
		Order("create_time ASC").
		Limit(limit).
		Find(&events).Error

	if err != nil {
		return nil, fmt.Errorf("failed to query pending outbox events: %w", err)
	}
	return events, nil
}

// Update 更新發件箱紀錄狀態與欄位 (包含 status, retry_count, error_message, update_time)
func (r *outboxRepoImpl) Update(ctx context.Context, outbox *db.Outbox) error {
	if err := r.db.WithContext(ctx).Save(outbox).Error; err != nil {
		return fmt.Errorf("failed to update outbox event: %w", err)
	}
	return nil
}
