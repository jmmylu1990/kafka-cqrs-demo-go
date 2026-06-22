package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"gorm.io/gorm"
)

type orderRepoImpl struct {
	db *gorm.DB
}

// NewOrderRepo 建立訂單 Repository 實作
func NewOrderRepo(database *gorm.DB) biz.OrderRepo {
	return &orderRepoImpl{db: database}
}

// Create 建立訂單紀錄
func (r *orderRepoImpl) Create(ctx context.Context, order *db.Order) error {
	if err := r.db.WithContext(ctx).Create(order).Error; err != nil {
		return fmt.Errorf("failed to insert order: %w", err)
	}
	return nil
}

// FindByID 根據 ID 查詢訂單
func (r *orderRepoImpl) FindByID(ctx context.Context, id string) (*db.Order, error) {
	var order db.Order
	if err := r.db.WithContext(ctx).First(&order, "order_id = ?", id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("order not found: %s", id)
		}
		return nil, fmt.Errorf("failed to query order: %w", err)
	}
	return &order, nil
}

// UpdateStatus 更新訂單狀態與取消原因
func (r *orderRepoImpl) UpdateStatus(ctx context.Context, id string, status string, cancelReason string) error {
	updates := map[string]interface{}{
		"status":        status,
		"cancel_reason": cancelReason,
	}
	if err := r.db.WithContext(ctx).Model(&db.Order{}).Where("order_id = ?", id).Updates(updates).Error; err != nil {
		return fmt.Errorf("failed to update order status: %w", err)
	}
	return nil
}

type productRepoImpl struct {
	db *gorm.DB
}

// NewProductRepo 建立商品庫存 Repository 實作
func NewProductRepo(database *gorm.DB) biz.ProductRepo {
	return &productRepoImpl{db: database}
}

// GetStock 獲取商品可用與預留庫存
func (r *productRepoImpl) GetStock(ctx context.Context, productID string) (*db.Inventory, error) {
	var inv db.Inventory
	if err := r.db.WithContext(ctx).First(&inv, "product_id = ?", productID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("product not found: %s", productID)
		}
		return nil, fmt.Errorf("failed to query product stock: %w", err)
	}
	return &inv, nil
}

// DecreaseStockSync 同步扣減可用庫存 (使用數據庫級別的防超賣保護)
func (r *productRepoImpl) DecreaseStockSync(ctx context.Context, productID string, quantity int) error {
	// 執行防超賣更新：當 stock >= quantity 時才進行扣減
	result := r.db.WithContext(ctx).Model(&db.Inventory{}).
		Where("product_id = ? AND stock >= ?", productID, quantity).
		UpdateColumn("stock", gorm.Expr("stock - ?", quantity))

	if result.Error != nil {
		return fmt.Errorf("failed to decrease stock: %w", result.Error)
	}

	if result.RowsAffected == 0 {
		return errors.New("insufficient stock or product not found")
	}

	return nil
}
