package biz

import (
	"context"
	"time"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
)

// OrderRepo 定義訂單資料庫存取介面 (DIP - 依賴反轉原則)
type OrderRepo interface {
	Create(ctx context.Context, order *db.Order) error
	FindByID(ctx context.Context, id string) (*db.Order, error)
	UpdateStatus(ctx context.Context, id string, status string, cancelReason string) error
}

// ProductRepo 定義商品庫存資料庫存取介面
type ProductRepo interface {
	GetStock(ctx context.Context, productID string) (*db.Inventory, error)
	DecreaseStockSync(ctx context.Context, productID string, quantity int) error
	ListHotProducts(ctx context.Context) ([]*db.Inventory, error)
	ListAll(ctx context.Context) ([]*db.Inventory, error)
	ReserveStockSync(ctx context.Context, productID string, quantity int, orderID string) error
	ReleaseStockSync(ctx context.Context, productID string, quantity int, orderID string) error
	ConfirmReservedStockSync(ctx context.Context, productID string, quantity int, orderID string) error
}

// OutboxRepo 定義可靠發件箱資料庫存取介面
type OutboxRepo interface {
	Save(ctx context.Context, outbox *db.Outbox) error
	GetPendingEvents(ctx context.Context, limit int) ([]*db.Outbox, error)
	Update(ctx context.Context, outbox *db.Outbox) error
	GetPendingEventsSharded(ctx context.Context, instanceIndex, instanceCount, limit int) ([]*db.Outbox, error)
	BulkUpdateStatus(ctx context.Context, ids []string, status string, errorMessage string) error
}

// CreateOrderRequest 建立訂單的請求結構體
type CreateOrderRequest struct {
	ProductID string `json:"productId" binding:"required"`
	Quantity  int    `json:"quantity" binding:"required,gt=0"`
	Price     int64  `json:"price" binding:"required,gt=0"`
	UserID    string `json:"userId" binding:"required"`
}

// CreateOrderResponse 建立訂單的業務回應結構體 (DTO)
type CreateOrderResponse struct {
	OrderID string `json:"orderId"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

// ProductStockResponse 商品庫存的業務回應結構體 (DTO，與資料庫實體解耦)
type ProductStockResponse struct {
	ProductID     string `json:"productId"`
	Stock         int    `json:"stock"`
	ReservedStock int    `json:"reservedStock"`
}

// PaymentSuccessEvent 支付成功事件定義 (事件驅動模式 Flow 3)
type PaymentSuccessEvent struct {
	OrderID     string    `json:"orderId"`
	ProductID   string    `json:"productId"`
	Quantity    int       `json:"quantity"`
	Price       int64     `json:"price"`
	UserID      string    `json:"userId"`
	Timestamp   time.Time `json:"timestamp"`
	Traceparent string    `json:"traceparent"`
}
