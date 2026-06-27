package data

import (
	"context"
	"fmt"
	"time"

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

// GetPendingEventsSharded 依據 CRC32(id) 餘數進行分區，查詢 PENDING 且重試次數少於 3 次的事件
func (r *outboxRepoImpl) GetPendingEventsSharded(ctx context.Context, index, count, limit int) ([]*db.Outbox, error) {
	var events []*db.Outbox
	// 使用 MySQL 的 CRC32 函數對字串 ID 進行 Hash 並求餘數，達到並行掃描互不衝突
	err := r.db.WithContext(ctx).
		Where("status = ? AND retry_count < ? AND CRC32(id) % ? = ?", "PENDING", 3, count, index).
		Order("create_time ASC").
		Limit(limit).
		Find(&events).Error

	if err != nil {
		return nil, fmt.Errorf("failed to query pending sharded outbox events: %w", err)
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

// BulkUpdateStatus 批次更新指定發件箱 ID 的狀態與錯誤訊息
func (r *outboxRepoImpl) BulkUpdateStatus(ctx context.Context, ids []string, status string, errorMessage string) error {
	if len(ids) == 0 {
		return nil
	}

	var err error
	if status == "PROCESSED" {
		// 成功投遞：直接將狀態改為 PROCESSED
		err = r.db.WithContext(ctx).Model(&db.Outbox{}).
			Where("id IN ?", ids).
			Updates(map[string]interface{}{
				"status":        "PROCESSED",
				"error_message": errorMessage,
				"update_time":   time.Now(),
			}).Error
	} else {
		// 投遞失敗：遞增重試次數，並當重試次數 >= 3 時自動標記為 FAILED
		err = r.db.WithContext(ctx).Model(&db.Outbox{}).
			Where("id IN ?", ids).
			Updates(map[string]interface{}{
				"retry_count":   gorm.Expr("retry_count + 1"),
				"status":        gorm.Expr("CASE WHEN retry_count + 1 >= 3 THEN 'FAILED' ELSE 'PENDING' END"),
				"error_message": errorMessage,
				"update_time":   time.Now(),
			}).Error
	}

	if err != nil {
		return fmt.Errorf("failed to bulk update outbox status: %w", err)
	}
	return nil
}
