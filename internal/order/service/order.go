package service

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
)

type OrderService struct {
	orderRepo   biz.OrderRepo
	productRepo biz.ProductRepo
}

// NewOrderService 建立訂單業務邏輯實體
func NewOrderService(orderRepo biz.OrderRepo, productRepo biz.ProductRepo) *OrderService {
	return &OrderService{
		orderRepo:   orderRepo,
		productRepo: productRepo,
	}
}

// CreateOrder 執行同步建立訂單與扣減庫存
func (s *OrderService) CreateOrder(ctx context.Context, req *biz.CreateOrderRequest) (*biz.CreateOrderResponse, error) {
	orderID := uuid.New().String()

	// 1. 同步扣減可用庫存
	if err := s.productRepo.DecreaseStockSync(ctx, req.ProductID, req.Quantity); err != nil {
		return nil, fmt.Errorf("failed to decrease stock: %w", err)
	}

	// 2. 建立訂單紀錄，初始狀態為 PENDING_PAYMENT
	order := &db.Order{
		OrderID:    orderID,
		ProductID:  req.ProductID,
		Quantity:   req.Quantity,
		Price:      req.Price,
		Status:     "PENDING_PAYMENT",
		CreateTime: time.Now(),
		UserID:     req.UserID,
	}

	if err := s.orderRepo.Create(ctx, order); err != nil {
		return nil, fmt.Errorf("failed to save order: %w", err)
	}

	// 3. 返回封裝好的商業 DTO 回應
	return &biz.CreateOrderResponse{
		OrderID: orderID,
		Status:  order.Status,
		Message: "訂單建立成功，待付款",
	}, nil
}

// GetOrder 查詢訂單詳情
func (s *OrderService) GetOrder(ctx context.Context, orderID string) (*db.Order, error) {
	return s.orderRepo.FindByID(ctx, orderID)
}

// GetProductStock 查詢商品目前可用庫存與預留庫存，並轉化為 DTO 返回
func (s *OrderService) GetProductStock(ctx context.Context, productID string) (*biz.ProductStockResponse, error) {
	inv, err := s.productRepo.GetStock(ctx, productID)
	if err != nil {
		return nil, err
	}

	return &biz.ProductStockResponse{
		ProductID:     inv.ProductID,
		Stock:         inv.Stock,
		ReservedStock: inv.ReservedStock,
	}, nil
}
