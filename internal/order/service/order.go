package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"time"

	"github.com/go-redsync/redsync/v4"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
)

type OrderService struct {
	orderRepo   biz.OrderRepo
	productRepo biz.ProductRepo
	redisClient *redis.Client
	rs          *redsync.Redsync
}

// NewOrderService 建立訂單業務邏輯實體
func NewOrderService(
	orderRepo biz.OrderRepo,
	productRepo biz.ProductRepo,
	redisClient *redis.Client,
	rs *redsync.Redsync,
) *OrderService {
	return &OrderService{
		orderRepo:   orderRepo,
		productRepo: productRepo,
		redisClient: redisClient,
		rs:          rs,
	}
}

// CreateOrder 執行同步建立訂單與扣減庫存
func (s *OrderService) CreateOrder(ctx context.Context, req *biz.CreateOrderRequest) (*biz.CreateOrderResponse, error) {
	orderID := uuid.New().String()

	// 1. 同步扣減可用庫存 (後續 Commit 會改為 Redis Lua 原子操作)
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

	// 3. 返回商業 DTO 回應
	return &biz.CreateOrderResponse{
		OrderID: orderID,
		Status:  order.Status,
		Message: "訂單建立成功，待付款",
	}, nil
}

// GetOrder 查詢訂單詳情 (DCL 快取防擊穿 & 防穿透)
func (s *OrderService) GetOrder(ctx context.Context, orderID string) (*db.Order, error) {
	cacheKey := "order:" + orderID

	// 1. 嘗試從 Redis 讀取快取
	val, err := s.redisClient.Get(ctx, cacheKey).Result()
	if err == nil {
		// 命中快取
		if val == "NULL" {
			// 命中空值快取 (防快取穿透)
			return nil, errors.New("order not found (cached)")
		}
		var order db.Order
		if err := json.Unmarshal([]byte(val), &order); err == nil {
			return &order, nil
		}
	}

	// 2. 快取未命中，獲取分散式鎖進行防擊穿 (DCL)
	lockKey := "lock:order:" + orderID
	mutex := s.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
	if err := mutex.LockContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	defer mutex.UnlockContext(ctx)

	// 3. 雙重檢查快取 (Double Check)
	val, err = s.redisClient.Get(ctx, cacheKey).Result()
	if err == nil {
		if val == "NULL" {
			return nil, errors.New("order not found (cached)")
		}
		var order db.Order
		if err := json.Unmarshal([]byte(val), &order); err == nil {
			return &order, nil
		}
	}

	zap.L().Info("[DCL] Redis 快取未命中且已獲取鎖，嘗試從 MySQL 查詢訂單", zap.String("orderId", orderID))

	// 4. 從 MySQL 查詢
	order, err := s.orderRepo.FindByID(ctx, orderID)
	if err != nil {
		// DB 亦無資料，寫入空值快取 (防快取穿透)，設定短 TTL (5 分鐘)
		_ = s.redisClient.Set(ctx, cacheKey, "NULL", time.Minute*5).Err()
		return nil, err
	}

	// 5. 將結果寫入 Redis 快取，設定隨機抖動 TTL (24 小時 + 0~60 分鐘) 防雪崩
	jitter := time.Duration(rand.Intn(3600)) * time.Second
	ttl := time.Hour*24 + jitter
	orderJSON, _ := json.Marshal(order)
	_ = s.redisClient.Set(ctx, cacheKey, string(orderJSON), ttl).Err()

	zap.L().Info("[DCL] 從 MySQL 讀取成功並已回寫 Redis 快取", zap.String("orderId", orderID), zap.Duration("ttl", ttl))

	return order, nil
}

// GetProductStock 查詢商品目前可用庫存與預留庫存 (DCL 快取防擊穿 & 防穿透)
func (s *OrderService) GetProductStock(ctx context.Context, productID string) (*biz.ProductStockResponse, error) {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	// 1. 嘗試從 Redis 讀取可用庫存
	stockVal, err1 := s.redisClient.Get(ctx, stockKey).Result()
	if err1 == nil {
		if stockVal == "NULL" {
			// 命中空值快取 (防快取穿透)
			return nil, errors.New("product not found (cached)")
		}
		// 進一步讀取預留庫存
		reservedVal, err2 := s.redisClient.Get(ctx, reservedKey).Result()
		if err2 == nil {
			stock, _ := strconv.Atoi(stockVal)
			reserved, _ := strconv.Atoi(reservedVal)
			return &biz.ProductStockResponse{
				ProductID:     productID,
				Stock:         stock,
				ReservedStock: reserved,
			}, nil
		}
	}

	// 2. 快取未置入，獲取鎖進行防擊穿 (DCL)
	lockKey := "lock:product:" + productID
	mutex := s.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
	if err := mutex.LockContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	defer mutex.UnlockContext(ctx)

	// 3. 雙重檢查 (Double Check)
	stockVal, err1 = s.redisClient.Get(ctx, stockKey).Result()
	if err1 == nil {
		if stockVal == "NULL" {
			return nil, errors.New("product not found (cached)")
		}
		reservedVal, err2 := s.redisClient.Get(ctx, reservedKey).Result()
		if err2 == nil {
			stock, _ := strconv.Atoi(stockVal)
			reserved, _ := strconv.Atoi(reservedVal)
			return &biz.ProductStockResponse{
				ProductID:     productID,
				Stock:         stock,
				ReservedStock: reserved,
			}, nil
		}
	}

	zap.L().Info("[DCL] Redis 快取未命中且已獲取鎖，嘗試從 MySQL 查詢商品庫存", zap.String("productId", productID))

	// 4. 從 MySQL 查詢
	inv, err := s.productRepo.GetStock(ctx, productID)
	if err != nil {
		// DB 亦無資料，快取空值防穿透，設定 5 分鐘 TTL
		_ = s.redisClient.Set(ctx, stockKey, "NULL", time.Minute*5).Err()
		return nil, err
	}

	// 5. 寫入 Redis 快取，設定 30 分鐘 TTL (後續 Commit 會改為熱點商品預熱與冷商品載入策略)
	ttl := time.Minute * 30
	_ = s.redisClient.Set(ctx, stockKey, inv.Stock, ttl).Err()
	_ = s.redisClient.Set(ctx, reservedKey, inv.ReservedStock, ttl).Err()

	zap.L().Info("[DCL] 從 MySQL 讀取成功並已回寫 Redis 快取", zap.String("productId", productID), zap.Duration("ttl", ttl))

	return &biz.ProductStockResponse{
		ProductID:     inv.ProductID,
		Stock:         inv.Stock,
		ReservedStock: inv.ReservedStock,
	}, nil
}
