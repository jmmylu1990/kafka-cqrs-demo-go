package data

import (
	"context"
	"errors"
	"fmt"
	"time"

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

// ListHotProducts 獲取所有標示為熱點的商品庫存資訊
func (r *productRepoImpl) ListHotProducts(ctx context.Context) ([]*db.Inventory, error) {
	var hotProducts []*db.Inventory
	if err := r.db.WithContext(ctx).Where("is_hot = ?", true).Find(&hotProducts).Error; err != nil {
		return nil, fmt.Errorf("failed to list hot products: %w", err)
	}
	return hotProducts, nil
}

// ListAll 獲取所有商品庫存資訊
func (r *productRepoImpl) ListAll(ctx context.Context) ([]*db.Inventory, error) {
	var inventories []*db.Inventory
	if err := r.db.WithContext(ctx).Find(&inventories).Error; err != nil {
		return nil, fmt.Errorf("failed to list all products: %w", err)
	}
	return inventories, nil
}

// ReserveStockSync 同步於 DB 中將可用庫存轉為預留庫存，並寫入預留紀錄 (本地事務)
func (r *productRepoImpl) ReserveStockSync(ctx context.Context, productID string, quantity int, orderID string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1. 扣減可用庫存，同時增加預留庫存，條件為可用庫存充足 (可用庫存 >= quantity)
		result := tx.Model(&db.Inventory{}).
			Where("product_id = ? AND stock >= ?", productID, quantity).
			Updates(map[string]interface{}{
				"stock":          gorm.Expr("stock - ?", quantity),
				"reserved_stock": gorm.Expr("reserved_stock + ?", quantity),
			})

		if result.Error != nil {
			return fmt.Errorf("failed to reserve stock in db: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return errors.New("insufficient stock or product not found in DB")
		}

		// 2. 寫入庫存預留明細紀錄，狀態為 RESERVED
		reservation := &db.StockReservation{
			OrderID:    orderID,
			ProductID:  productID,
			Quantity:   quantity,
			Status:     "RESERVED",
			UpdateTime: time.Now(),
		}
		if err := tx.Create(reservation).Error; err != nil {
			return fmt.Errorf("failed to create stock reservation: %w", err)
		}

		return nil
	})
}

// ReleaseStockSync 同步於 DB 中釋放預留庫存，退回可用庫存，並更新預留明細狀態為 RELEASED (本地事務)
func (r *productRepoImpl) ReleaseStockSync(ctx context.Context, productID string, quantity int, orderID string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1. 減少預留庫存，同時退回可用庫存，條件為預留庫存充足 (預留庫存 >= quantity)
		result := tx.Model(&db.Inventory{}).
			Where("product_id = ? AND reserved_stock >= ?", productID, quantity).
			Updates(map[string]interface{}{
				"stock":          gorm.Expr("stock + ?", quantity),
				"reserved_stock": gorm.Expr("reserved_stock - ?", quantity),
			})

		if result.Error != nil {
			return fmt.Errorf("failed to release stock in db: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return errors.New("insufficient reserved stock in DB to release")
		}

		// 2. 更新庫存預留明細紀錄為 RELEASED
		err := tx.Model(&db.StockReservation{}).
			Where("order_id = ? AND product_id = ?", orderID, productID).
			Updates(map[string]interface{}{
				"status":      "RELEASED",
				"update_time": time.Now(),
			}).Error
		if err != nil {
			return fmt.Errorf("failed to update stock reservation status: %w", err)
		}

		return nil
	})
}

// ConfirmReservedStockSync 同步於 DB 中將預留庫存確認扣減，更新狀態為 COMPLETED (本地事務)
func (r *productRepoImpl) ConfirmReservedStockSync(ctx context.Context, productID string, quantity int, orderID string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1. 扣減預留庫存 (此時 stock 已經在 Reserve 階段扣減，故僅需減少 reserved_stock)
		result := tx.Model(&db.Inventory{}).
			Where("product_id = ? AND reserved_stock >= ?", productID, quantity).
			UpdateColumn("reserved_stock", gorm.Expr("reserved_stock - ?", quantity))

		if result.Error != nil {
			return fmt.Errorf("failed to confirm reserved stock in db: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return errors.New("insufficient reserved stock in DB to confirm")
		}

		// 2. 更新庫存預留明細狀態為 COMPLETED
		err := tx.Model(&db.StockReservation{}).
			Where("order_id = ? AND product_id = ?", orderID, productID).
			Updates(map[string]interface{}{
				"status":      "COMPLETED",
				"update_time": time.Now(),
			}).Error
		if err != nil {
			return fmt.Errorf("failed to update stock reservation status: %w", err)
		}

		return nil
	})
}
