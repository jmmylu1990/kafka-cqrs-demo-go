package biz

import "time"

// OrderCreatedEvent 訂單建立事件，用於 Kafka CQRS 異步同步落庫
type OrderCreatedEvent struct {
	OrderID     string    `json:"orderId"`
	ProductID   string    `json:"productId"`
	Quantity    int       `json:"quantity"`
	Price       int64     `json:"price"`
	UserID      string    `json:"userId"`
	Timestamp   time.Time `json:"timestamp"`
	Traceparent string    `json:"traceparent"`
}
