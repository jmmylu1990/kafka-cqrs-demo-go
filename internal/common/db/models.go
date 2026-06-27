package db

import "time"

// Order 訂單實體模型
type Order struct {
	OrderID      string    `gorm:"column:order_id;primaryKey;type:varchar(64)" json:"orderId"`
	ProductID    string    `gorm:"column:product_id;type:varchar(64);not null" json:"productId"`
	Quantity     int       `gorm:"column:quantity;not null" json:"quantity"`
	Price        int64     `gorm:"column:price;not null" json:"price"`
	Status       string    `gorm:"column:status;type:varchar(32);not null" json:"status"` // CREATED, PENDING_PAYMENT, PAID, CANCELLED
	CancelReason string    `gorm:"column:cancel_reason;type:varchar(255)" json:"cancelReason"`
	CreateTime   time.Time `gorm:"column:create_time;not null" json:"createTime"`
	UserID       string    `gorm:"column:user_id;type:varchar(64);not null" json:"userId"`
}

// TableName 設定 Order 對應的資料庫資料表名稱
func (Order) TableName() string {
	return "t_order"
}

// Inventory 商品庫存實體模型
type Inventory struct {
	ProductID     string `gorm:"column:product_id;primaryKey;type:varchar(64)" json:"productId"`
	Stock         int    `gorm:"column:stock;not null" json:"stock"`                  // 可用庫存
	ReservedStock int    `gorm:"column:reserved_stock;not null" json:"reservedStock"` // 預留庫存
	IsHot         bool   `gorm:"column:is_hot;not null;default:false" json:"isHot"`   // 是否為熱點商品 (快取預熱分離用)
	Version       int64  `gorm:"column:version;not null;default:0" json:"version"`    // 樂觀鎖版本號 (防併發落庫衝突)
}

// TableName 設定 Inventory 對應的資料表名稱
func (Inventory) TableName() string {
	return "t_inventory"
}

// StockReservation 庫存預留明細模型
type StockReservation struct {
	OrderID    string    `gorm:"column:order_id;primaryKey;type:varchar(64)" json:"orderId"`
	ProductID  string    `gorm:"column:product_id;type:varchar(64);not null" json:"productId"`
	Quantity   int       `gorm:"column:quantity;not null" json:"quantity"`
	Status     string    `gorm:"column:status;type:varchar(32);not null" json:"status"` // RESERVED, COMPLETED, RELEASED, REFUNDED
	UpdateTime time.Time `gorm:"column:update_time;not null" json:"updateTime"`
}

// TableName 設定 StockReservation 對應的資料表名稱
func (StockReservation) TableName() string {
	return "t_stock_reservation"
}

// Wallet 錢包帳戶模型 (模擬外部金流資料庫)
type Wallet struct {
	UserID  string `gorm:"column:user_id;primaryKey;type:varchar(64)" json:"userId"`
	Balance int64  `gorm:"column:balance;not null" json:"balance"` // 錢包餘額 (單位: 分)
}

// TableName 設定 Wallet 對應的資料表名稱
func (Wallet) TableName() string {
	return "t_wallet"
}

// WalletTransaction 錢包交易明細模型 (模擬外部金流流水)
type WalletTransaction struct {
	TransactionID string    `gorm:"column:transaction_id;primaryKey;type:varchar(64)" json:"transactionId"`
	UserID        string    `gorm:"column:user_id;type:varchar(64);not null" json:"userId"`
	OrderID       string    `gorm:"column:order_id;type:varchar(64);not null" json:"orderId"`
	Amount        int64     `gorm:"column:amount;not null" json:"amount"`
	Type          string    `gorm:"column:type;type:varchar(32);not null" json:"type"`     // DEBIT (扣款), REFUND (退款)
	Status        string    `gorm:"column:status;type:varchar(32);not null" json:"status"` // SUCCESS, FAILED
	CreateTime    time.Time `gorm:"column:create_time;not null" json:"createTime"`
}

// TableName 設定 WalletTransaction 對應的資料表名稱
func (WalletTransaction) TableName() string {
	return "t_wallet_transaction"
}

// DlqMessage 死信佇列持久化模型
type DlqMessage struct {
	ID             string    `gorm:"column:id;primaryKey;type:varchar(64)" json:"id"`
	MessageContent string    `gorm:"column:message_content;type:text;not null" json:"messageContent"` // 原始 Kafka 訊息 JSON
	Topic          string    `gorm:"column:topic;type:varchar(128);not null" json:"topic"`
	ErrorMessage   string    `gorm:"column:error_message;type:varchar(500)" json:"errorMessage"`
	Status         string    `gorm:"column:status;type:varchar(32);not null" json:"status"` // PENDING, REPROCESSED, FAILED
	CreateTime     time.Time `gorm:"column:create_time;not null" json:"createTime"`
}

// TableName 設定 DlqMessage 對應的資料表名稱
func (DlqMessage) TableName() string {
	return "t_dlq_message"
}

// PaymentRefundRetryTask 退款失敗重試任務模型
type PaymentRefundRetryTask struct {
	ID               string    `gorm:"column:id;primaryKey;type:varchar(64)" json:"id"`
	UserID           string    `gorm:"column:user_id;type:varchar(64);not null" json:"userId"`
	OrderID          string    `gorm:"column:order_id;type:varchar(64);not null" json:"orderId"`
	Amount           int64     `gorm:"column:amount;not null" json:"amount"`
	RetryCount       int       `gorm:"column:retry_count;not null;default:0" json:"retryCount"`
	Status           string    `gorm:"column:status;type:varchar(32);not null" json:"status"` // PENDING, SUCCESS, FAILED
	LastErrorMessage string    `gorm:"column:last_error_message;type:varchar(500)" json:"lastErrorMessage"`
	NextRetryTime    time.Time `gorm:"column:next_retry_time;not null" json:"nextRetryTime"`
	CreateTime       time.Time `gorm:"column:create_time;not null" json:"createTime"`
	UpdateTime       time.Time `gorm:"column:update_time;not null" json:"updateTime"`
}

// TableName 設定 PaymentRefundRetryTask 對應的資料表名稱
func (PaymentRefundRetryTask) TableName() string {
	return "t_payment_refund_retry_task"
}

// Outbox 可靠發件箱事件模型 (傳統 CQRS 模式用)
type Outbox struct {
	ID           string    `gorm:"column:id;primaryKey;type:varchar(64)" json:"id"`
	Topic        string    `gorm:"column:topic;type:varchar(128);not null" json:"topic"`
	MessageKey   string    `gorm:"column:message_key;type:varchar(128);not null" json:"messageKey"` // 訊息分區 Key (例如 orderId)
	Payload      string    `gorm:"column:payload;type:text;not null" json:"payload"`                // 訊息的 JSON 內容
	Status       string    `gorm:"column:status;type:varchar(32);not null;index:idx_status_create,priority:1" json:"status"`           // PENDING, PROCESSED, FAILED
	RetryCount   int       `gorm:"column:retry_count;not null;default:0" json:"retryCount"`
	ErrorMessage string    `gorm:"column:error_message;type:varchar(500)" json:"errorMessage"`
	CreateTime   time.Time `gorm:"column:create_time;not null;index:idx_status_create,priority:2" json:"createTime"`
	UpdateTime   time.Time `gorm:"column:update_time;not null" json:"updateTime"`
}

// TableName 設定 Outbox 對應的資料表名稱
func (Outbox) TableName() string {
	return "t_outbox"
}
