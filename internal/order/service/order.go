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
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	orderData "github.com/vanliou/kafka-cqrs-demo-go/internal/order/data"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

type OrderService struct {
	orderRepo   biz.OrderRepo
	productRepo biz.ProductRepo
	outboxRepo  biz.OutboxRepo
	redisClient *redis.Client
	rs          *redsync.Redsync
	db          *gorm.DB
	sfGroup     singleflight.Group
}

// NewOrderService 建立訂單業務邏輯實體
func NewOrderService(
	orderRepo biz.OrderRepo,
	productRepo biz.ProductRepo,
	outboxRepo biz.OutboxRepo,
	redisClient *redis.Client,
	rs *redsync.Redsync,
	database *gorm.DB,
) *OrderService {
	return &OrderService{
		orderRepo:   orderRepo,
		productRepo: productRepo,
		outboxRepo:  outboxRepo,
		redisClient: redisClient,
		rs:          rs,
		db:          database,
	}
}

// CreateOrder 執行原子預扣快取庫存並雙寫發件箱紀錄至 MySQL (可靠發件箱模式)
func (s *OrderService) CreateOrder(ctx context.Context, req *biz.CreateOrderRequest) (*biz.CreateOrderResponse, error) {
	orderID := uuid.New().String()

	// 1. 在 Redis 進行原子庫存預留 (含冷熱快取載入與 DCL)
	if err := s.reserveStockWithCache(ctx, req.ProductID, req.Quantity); err != nil {
		telemetry.OrderCreatedTotal.WithLabelValues("failure").Inc()
		return nil, fmt.Errorf("failed to reserve stock in cache: %w", err)
	}

	// 寫入活躍商品標記 (TTL 5分鐘) 以防對帳排程與下單落庫非同步鏈路發生併發競態
	activeKey := "active:product:" + req.ProductID
	if err := s.redisClient.Set(ctx, activeKey, "1", 5*time.Minute).Err(); err != nil {
		zap.L().Warn("failed to set active product tag in Redis", zap.String("productId", req.ProductID), zap.Error(err))
	}

	// 2. 將訂單事件封裝成 JSON payload (含全鏈路追蹤資訊)
	event := &biz.OrderCreatedEvent{
		OrderID:     orderID,
		ProductID:   req.ProductID,
		Quantity:    req.Quantity,
		Price:       req.Price,
		UserID:      req.UserID,
		Timestamp:   time.Now(),
		Traceparent: telemetry.InjectTraceparent(ctx),
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		// 序列化失敗，執行 Redis 補償釋放
		_ = s.ReleaseStockInCache(ctx, req.ProductID, req.Quantity)
		telemetry.OrderCreatedTotal.WithLabelValues("failure").Inc()
		return nil, fmt.Errorf("failed to marshal order created event: %w", err)
	}

	// 3. 寫入可靠發件箱 t_outbox 表，初始狀態為 PENDING
	// 使用 productID 作為 MessageKey，優化 Kafka 分區鍵路由，消除 GORM 落庫併發行鎖競爭
	outbox := &db.Outbox{
		ID:           orderID,
		Topic:        "order-events",
		MessageKey:   req.ProductID,
		Payload:      string(eventBytes),
		Status:       "PENDING",
		RetryCount:   0,
		ErrorMessage: "",
		CreateTime:   time.Now(),
		UpdateTime:   time.Now(),
	}

	if err := s.outboxRepo.Save(ctx, outbox); err != nil {
		// MySQL 寫入失敗，執行 Redis 補償釋放
		_ = s.ReleaseStockInCache(ctx, req.ProductID, req.Quantity)
		telemetry.OrderCreatedTotal.WithLabelValues("failure").Inc()
		return nil, fmt.Errorf("failed to save outbox event: %w", err)
	}

	zap.L().Info("[Outbox] 下單成功，快取已扣減且已寫入可靠發件箱", zap.String("orderId", orderID), zap.String("productId", req.ProductID))
	telemetry.OrderCreatedTotal.WithLabelValues("success").Inc()

	// 4. 返回商業 DTO 回應
	return &biz.CreateOrderResponse{
		OrderID: orderID,
		Status:  "PENDING_PAYMENT",
		Message: "訂單建立成功，待付款 (可靠非同步同步中)",
	}, nil
}

// GetOrder 查詢訂單詳情 (DCL 快取防擊穿 & 防穿透 + singleflight 單機併發合併 DoChan 帶超時安全閥)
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

	// 2. 快取未命中，使用 singleflight 合併本機伺服器的相同 orderID 併發請求 (DoChan 帶超時安全閥)
	ch := s.sfGroup.DoChan(orderID, func() (interface{}, error) {
		// 以下區塊在本機對相同 orderID 的並發請求中，只會有一個協程（Goroutine）進入執行

		// 2.1 獲取分散式鎖進行防擊穿 (DCL)
		lockKey := "lock:order:" + orderID
		mutex := s.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
		if err := mutex.LockContext(ctx); err != nil {
			return nil, fmt.Errorf("failed to acquire lock: %w", err)
		}
		defer mutex.UnlockContext(ctx)

		// 2.2 雙重檢查快取 (Double Check)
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

		zap.L().Info("[DCL-Singleflight] 本機併發合併成功，僅單個協程搶分散式鎖並查詢 MySQL", zap.String("orderId", orderID))

		// 2.3 從 MySQL 查詢
		order, err := s.orderRepo.FindByID(ctx, orderID)
		if err != nil {
			// DB 亦無資料，寫入空值快取 (防快取穿透)，設定短 TTL (5 分鐘)
			_ = s.redisClient.Set(ctx, cacheKey, "NULL", time.Minute*5).Err()
			return nil, err
		}

		// 2.4 將結果寫入 Redis 快取，設定隨機抖動 TTL (24 小時 + 0~60 分鐘) 防雪崩
		jitter := time.Duration(rand.Intn(3600)) * time.Second
		ttl := time.Hour*24 + jitter
		orderJSON, _ := json.Marshal(order)
		_ = s.redisClient.Set(ctx, cacheKey, string(orderJSON), ttl).Err()

		zap.L().Info("[DCL] 從 MySQL 讀取成功並已回寫 Redis 快取", zap.String("orderId", orderID), zap.Duration("ttl", ttl))

		return order, nil
	})

	var result singleflight.Result
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(2 * time.Second):
		return nil, errors.New("timeout waiting for singleflight order result")
	case result = <-ch:
	}

	if result.Err != nil {
		return nil, result.Err
	}

	// 輸出日誌記錄併發共享成果，便於觀察 singleflight 效益
	if result.Shared {
		zap.L().Info("[Singleflight] 成功共享了其他協程的查詢結果 (無查資料庫與加鎖開銷)", zap.String("orderId", orderID))
	}

	return result.Val.(*db.Order), nil
}

// GetProductStock 查詢商品目前可用庫存與預留庫存 (DCL 快取防擊穿 & 防穿透 + singleflight 單機併發合併 DoChan 帶超時安全閥)
func (s *OrderService) GetProductStock(ctx context.Context, productID string) (*biz.ProductStockResponse, error) {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	// 1. 嘗試從 Redis 讀取可用庫存與預留庫存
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

	// 2. 快取未置入，使用 singleflight 合併本機伺服器的相同 productID 併發請求 (DoChan 帶超時安全閥)
	ch := s.sfGroup.DoChan(productID, func() (interface{}, error) {
		// 以下區塊在本機對相同 productID 的並發請求中，只會有一個協程（Goroutine）進入執行

		// 2.1 獲取鎖進行防擊穿 (DCL)
		lockKey := "lock:product:" + productID
		mutex := s.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
		if err := mutex.LockContext(ctx); err != nil {
			return nil, fmt.Errorf("failed to acquire lock: %w", err)
		}
		defer mutex.UnlockContext(ctx)

		// 2.2 雙重檢查 (Double Check)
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

		zap.L().Info("[DCL-Singleflight] 本機商品庫存併發合併成功，僅單個協程搶分散式鎖並查詢 MySQL", zap.String("productId", productID))

		// 2.3 從 MySQL 查詢
		inv, err := s.productRepo.GetStock(ctx, productID)
		if err != nil {
			// DB 亦無資料，快取空值防穿透，設定 5 分鐘 TTL
			_ = s.redisClient.Set(ctx, stockKey, "NULL", time.Minute*5).Err()
			return nil, err
		}

		// 2.4 寫入 Redis 快取，依商品冷熱屬性決定快取生命週期 (TTL)
		var ttl time.Duration
		if inv.IsHot {
			// 熱點商品給予 1 天 (24 小時) + 隨機抖動 TTL
			jitter := time.Duration(rand.Intn(7200)) * time.Second
			ttl = time.Hour*24 + jitter
		} else {
			// 冷商品給予 60 秒 short-lived TTL
			ttl = time.Second * 60
		}

		_ = s.redisClient.Set(ctx, stockKey, inv.Stock, ttl).Err()
		_ = s.redisClient.Set(ctx, reservedKey, inv.ReservedStock, ttl).Err()

		zap.L().Info("[DCL] 從 MySQL 讀取成功並已回寫 Redis 快取", zap.String("productId", productID), zap.Duration("ttl", ttl))

		return &biz.ProductStockResponse{
			ProductID:     inv.ProductID,
			Stock:         inv.Stock,
			ReservedStock: inv.ReservedStock,
		}, nil
	})

	var result singleflight.Result
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(2 * time.Second):
		return nil, errors.New("timeout waiting for singleflight product stock result")
	case result = <-ch:
	}

	if result.Err != nil {
		return nil, result.Err
	}

	// 輸出日誌記錄併發共享成果，便於觀察 singleflight 效益
	if result.Shared {
		zap.L().Info("[Singleflight] 商品庫存查詢成功共享了其他協程的結果 (無查資料庫與加鎖開銷)", zap.String("productId", productID))
	}

	return result.Val.(*biz.ProductStockResponse), nil
}

// PrewarmHotProducts 預熱熱點商品庫存快取 (1天 TTL)
func (s *OrderService) PrewarmHotProducts(ctx context.Context) error {
	hotProducts, err := s.productRepo.ListHotProducts(ctx)
	if err != nil {
		return fmt.Errorf("failed to list hot products from DB: %w", err)
	}

	zap.L().Info("開始預熱熱點商品庫存快取...", zap.Int("count", len(hotProducts)))

	for _, p := range hotProducts {
		stockKey := "{product:" + p.ProductID + "}:stock"
		reservedKey := "{product:" + p.ProductID + "}:reserved"

		// 熱點商品 1 天 TTL + 隨機抖動 (0~2小時)
		jitter := time.Duration(rand.Intn(7200)) * time.Second
		ttl := time.Hour*24 + jitter

		if err := s.redisClient.Set(ctx, stockKey, p.Stock, ttl).Err(); err != nil {
			return fmt.Errorf("failed to prewarm stock for %s: %w", p.ProductID, err)
		}
		if err := s.redisClient.Set(ctx, reservedKey, p.ReservedStock, ttl).Err(); err != nil {
			return fmt.Errorf("failed to prewarm reserved stock for %s: %w", p.ProductID, err)
		}

		zap.L().Info("已預熱熱點商品庫存",
			zap.String("productId", p.ProductID),
			zap.Int("stock", p.Stock),
			zap.Int("reserved", p.ReservedStock),
			zap.Duration("ttl", ttl),
		)
	}

	return nil
}

// reserveStockWithCache 於 Redis 快取中原子預扣可用庫存
func (s *OrderService) reserveStockWithCache(ctx context.Context, productID string, quantity int) error {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	// 1. 執行 Lua 預留腳本
	res, err := orderData.ReserveScript.Run(ctx, s.redisClient, []string{stockKey, reservedKey}, quantity).Result()
	if err != nil {
		return fmt.Errorf("failed to execute reserve Lua script: %w", err)
	}

	status := res.(int64)
	if status == 1 {
		return nil // 預留成功
	}
	if status == 0 {
		return errors.New("insufficient stock in cache") // 庫存不足
	}

	// status == -1: 快取未命中，需要從 DB 載入 (DCL) 並重試
	return s.loadAndRetryReserve(ctx, productID, quantity)
}

// loadAndRetryReserve 分散式鎖定從資料庫載入庫存快取並重試 Lua 預留
func (s *OrderService) loadAndRetryReserve(ctx context.Context, productID string, quantity int) error {
	lockKey := "lock:product:" + productID
	mutex := s.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
	if err := mutex.LockContext(ctx); err != nil {
		return fmt.Errorf("failed to acquire lock for loading stock: %w", err)
	}
	defer mutex.UnlockContext(ctx)

	// 雙重檢查：再次呼叫 Lua 預留腳本
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"
	res, err := orderData.ReserveScript.Run(ctx, s.redisClient, []string{stockKey, reservedKey}, quantity).Result()
	if err == nil {
		status := res.(int64)
		if status == 1 {
			return nil
		}
		if status == 0 {
			return errors.New("insufficient stock in cache")
		}
	}

	// 依舊未命中，從 DB 查詢
	inv, err := s.productRepo.GetStock(ctx, productID)
	if err != nil {
		// DB 亦無此商品，快取空值 "NULL" 5 分鐘防快取穿透
		_ = s.redisClient.Set(ctx, stockKey, "NULL", time.Minute*5).Err()
		return fmt.Errorf("product not found in DB: %w", err)
	}

	// 依據是否為熱點商品，寫入快取並給予不同 TTL
	var ttl time.Duration
	if inv.IsHot {
		jitter := time.Duration(rand.Intn(7200)) * time.Second
		ttl = time.Hour*24 + jitter
	} else {
		ttl = time.Second * 60
	}

	if err := s.redisClient.Set(ctx, stockKey, inv.Stock, ttl).Err(); err != nil {
		return fmt.Errorf("failed to set stock cache: %w", err)
	}
	if err := s.redisClient.Set(ctx, reservedKey, inv.ReservedStock, ttl).Err(); err != nil {
		return fmt.Errorf("failed to set reserved stock cache: %w", err)
	}

	zap.L().Info("[DCL-Reserve] 從 MySQL 載入庫存至快取成功",
		zap.String("productId", productID),
		zap.Int("stock", inv.Stock),
		zap.Duration("ttl", ttl),
	)

	// 再次執行 Lua 腳本
	res, err = orderData.ReserveScript.Run(ctx, s.redisClient, []string{stockKey, reservedKey}, quantity).Result()
	if err != nil {
		return fmt.Errorf("failed to retry reserve Lua script after loading: %w", err)
	}

	status := res.(int64)
	if status == 1 {
		return nil
	}
	if status == 0 {
		return errors.New("insufficient stock")
	}

	return errors.New("unexpected state during cache reserve retry")
}

// ReleaseStockInCache 補償機制：釋放 Redis 中已預留的庫存
func (s *OrderService) ReleaseStockInCache(ctx context.Context, productID string, quantity int) error {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	res, err := orderData.ReleaseScript.Run(ctx, s.redisClient, []string{stockKey, reservedKey}, quantity).Result()
	if err != nil {
		zap.L().Error("failed to execute release Lua script", zap.String("productId", productID), zap.Error(err))
		return err
	}

	status := res.(int64)
	if status == 1 {
		zap.L().Info("successfully released reserved stock in cache", zap.String("productId", productID), zap.Int("quantity", quantity))
		return nil
	}

	// status == 0: 預留庫存不足 (可能有髒資料)；status == -1: 快取不存在。
	// 因為是補償操作，日誌警告即可，不中斷主流程
	zap.L().Warn("failed to release reserved stock in cache (insufficient reserved stock or cache expired)",
		zap.String("productId", productID),
		zap.Int64("status", status),
	)
	return nil
}
