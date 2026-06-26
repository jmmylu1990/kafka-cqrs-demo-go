package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"time"

	"github.com/dtm-labs/client/dtmcli"
	"github.com/gin-gonic/gin"
	"github.com/go-redsync/redsync/v4"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	orderData "github.com/vanliou/kafka-cqrs-demo-go/internal/order/data"
	orderTasks "github.com/vanliou/kafka-cqrs-demo-go/internal/order/tasks"
	paymentTasks "github.com/vanliou/kafka-cqrs-demo-go/internal/payment/tasks"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type SagaController struct {
	db          *gorm.DB
	dtmServer   string
	asynqClient *asynq.Client
	redisClient *redis.Client
	rs          *redsync.Redsync
	productRepo biz.ProductRepo
}

// NewSagaController 建立 DTM Saga 分散式交易控制器
func NewSagaController(
	database *gorm.DB,
	dtmServer string,
	asynqClient *asynq.Client,
	redisClient *redis.Client,
	rs *redsync.Redsync,
	productRepo biz.ProductRepo,
) *SagaController {
	return &SagaController{
		db:          database,
		dtmServer:   dtmServer,
		asynqClient: asynqClient,
		redisClient: redisClient,
		rs:          rs,
		productRepo: productRepo,
	}
}

type SagaOrderRequest struct {
	OrderID   string `json:"orderId"`
	ProductID string `json:"productId" binding:"required"`
	Quantity  int    `json:"quantity" binding:"required,gt=0"`
	Price     int64  `json:"price" binding:"required,gt=0"`
	UserID    string `json:"userId" binding:"required"`
}

// CreateOrderSaga 發起 DTM Saga 分散式結帳交易流程
func (ctrl *SagaController) CreateOrderSaga(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 產生唯一的訂單 ID
	if req.OrderID == "" {
		req.OrderID = fmt.Sprintf("saga-order-%d", time.Now().UnixNano())
	}

	zap.L().Info("[Saga] 收到下單請求，開始編排 DTM Saga 分散式交易", zap.String("orderId", req.OrderID))

	// 高併發優化：在提交 DTM Saga 交易之前，先在 Redis 中進行快取原子預扣庫存
	if err := ctrl.reserveStockWithCache(c.Request.Context(), req.ProductID, req.Quantity); err != nil {
		zap.L().Warn("[Saga] Redis 快取預留庫存失敗，直接攔截下單請求", zap.String("orderId", req.OrderID), zap.Error(err))
		c.JSON(http.StatusConflict, gin.H{"error": fmt.Sprintf("failed to reserve stock in cache: %v", err)})
		return
	}

	// 設定本機 HTTP 的微服務路由步驟 (使用 host.docker.internal 以允許 DTM 容器內連向宿主機的 order-service)
	localSvc := "http://host.docker.internal:8081"

	saga := dtmcli.NewSaga(ctrl.dtmServer, req.OrderID).
		Add(localSvc+"/api/saga/inventory/reserve", localSvc+"/api/saga/inventory/cancel-reserve", req).
		Add(localSvc+"/api/saga/order/create", localSvc+"/api/saga/order/cancel-order", req).
		Add(localSvc+"/api/saga/payment/debit", localSvc+"/api/saga/payment/refund", req)

	// 提交 Saga 分散式交易協調
	if err := saga.Submit(); err != nil {
		zap.L().Error("[Saga] 提交交易協調失敗，執行 Redis 補償釋放", zap.Error(err))
		// 補償釋放 Redis 庫存
		_ = ctrl.releaseStockInCache(c.Request.Context(), req.ProductID, req.Quantity)
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to submit saga transaction: %v", err)})
		return
	}

	// 投遞延遲任務以處理支付超時 (正式為 15 分鐘，測試商品為 10 秒)
	delay := 15 * time.Minute
	if req.ProductID == "PROD-002" || req.ProductID == "PROD-TIMEOUT" {
		delay = 10 * time.Second
		zap.L().Info("[Saga] 檢測到測試商品，將超時延遲設為 10 秒", zap.String("orderId", req.OrderID))
	}

	task, err := orderTasks.NewPaymentDeadlineTask(req.OrderID, req.ProductID, req.Quantity)
	if err != nil {
		zap.L().Error("[Saga] 建立支付超時任務失敗", zap.Error(err))
	} else {
		_, err = ctrl.asynqClient.EnqueueContext(c.Request.Context(), task, asynq.ProcessIn(delay))
		if err != nil {
			zap.L().Error("[Saga] 投遞支付超時任務失敗", zap.Error(err))
		} else {
			zap.L().Info("[Saga] 成功投遞支付超時任務", zap.String("orderId", req.OrderID), zap.Duration("delay", delay))
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"message": "Saga transaction successfully submitted!",
		"orderId": req.OrderID,
		"status":  "PROCESSING",
	})
}

// SagaReserveStock 庫存預留 Try 步驟
func (ctrl *SagaController) SagaReserveStock(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 解析 DTM 傳遞過來的子事務屏障參數
	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	// 透過 Barrier 執行業務邏輯，防空補償、懸掛與重複提交
	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		// 1. 檢查商品在 DB 的可用庫存是否足夠
		var inv db.Inventory
		if err := tx.Where("product_id = ?", req.ProductID).First(&inv).Error; err != nil {
			return fmt.Errorf("product not found in DB: %w", err)
		}
		if inv.Stock < req.Quantity {
			return errors.New("insufficient DB stock")
		}

		// 2. 扣除 DB 可用庫存，增加 DB 預留庫存
		res := tx.Model(&db.Inventory{}).
			Where("product_id = ? AND stock >= ?", req.ProductID, req.Quantity).
			Updates(map[string]interface{}{
				"stock":          gorm.Expr("stock - ?", req.Quantity),
				"reserved_stock": gorm.Expr("reserved_stock + ?", req.Quantity),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return errors.New("failed to deduct stock concurrently")
		}

		// 3. 寫入一筆 StockReservation 明細，狀態為 RESERVED
		reservation := &db.StockReservation{
			OrderID:    req.OrderID,
			ProductID:  req.ProductID,
			Quantity:   req.Quantity,
			Status:     "RESERVED",
			UpdateTime: time.Now(),
		}
		return tx.Create(reservation).Error
	})

	if err != nil {
		tx.Rollback()
		zap.L().Warn("[Saga-Inventory] 庫存預留失敗，回傳 FAILURE", zap.String("orderId", req.OrderID), zap.Error(err))
		// 回傳 StatusConflict (409) 與 dtmcli.ResultFailure 讓 DTM 立即中斷並發起 Saga 補償 (Rollback)
		c.JSON(http.StatusConflict, gin.H{"dtm_result": dtmcli.ResultFailure})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Inventory] 庫存預留成功，回傳 SUCCESS", zap.String("orderId", req.OrderID))
	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// SagaCancelReserveStock 庫存預留 Revert 步驟
func (ctrl *SagaController) SagaCancelReserveStock(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		// 1. 釋放 DB 預留庫存，退回可用庫存
		res := tx.Model(&db.Inventory{}).
			Where("product_id = ? AND reserved_stock >= ?", req.ProductID, req.Quantity).
			Updates(map[string]interface{}{
				"stock":          gorm.Expr("stock + ?", req.Quantity),
				"reserved_stock": gorm.Expr("reserved_stock - ?", req.Quantity),
			})
		if res.Error != nil {
			return res.Error
		}

		// 2. 更新庫存預留明細狀態為 RELEASED
		return tx.Model(&db.StockReservation{}).
			Where("order_id = ? AND product_id = ?", req.OrderID, req.ProductID).
			Update("status", "RELEASED").Error
	})

	if err != nil {
		tx.Rollback()
		zap.L().Error("[Saga-Inventory] 釋放預留庫存失敗，觸發重試", zap.String("orderId", req.OrderID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Inventory] 釋放預留庫存成功 (補償完成)", zap.String("orderId", req.OrderID))

	// 交易回滾補償：非同步加回 Redis 快取可用庫存
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ctrl.releaseStockInCache(ctx, req.ProductID, req.Quantity)
	}()

	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// SagaCreateOrder 訂單建立 Try 步驟
func (ctrl *SagaController) SagaCreateOrder(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		order := &db.Order{
			OrderID:    req.OrderID,
			ProductID:  req.ProductID,
			Quantity:   req.Quantity,
			Price:      req.Price,
			Status:     "PENDING_PAYMENT",
			UserID:     req.UserID,
			CreateTime: time.Now(),
		}
		return tx.Create(order).Error
	})

	if err != nil {
		tx.Rollback()
		zap.L().Warn("[Saga-Order] 訂單建立失敗", zap.String("orderId", req.OrderID), zap.Error(err))
		c.JSON(http.StatusConflict, gin.H{"dtm_result": dtmcli.ResultFailure})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Order] 訂單建立成功", zap.String("orderId", req.OrderID))
	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// SagaCancelOrder 訂單建立 Revert 步驟
func (ctrl *SagaController) SagaCancelOrder(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		return tx.Model(&db.Order{}).
			Where("order_id = ?", req.OrderID).
			Updates(map[string]interface{}{
				"status":        "CANCELLED",
				"cancel_reason": "Saga checkout aborted or payment failed",
			}).Error
	})

	if err != nil {
		tx.Rollback()
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Order] 訂單取消成功 (補償完成)", zap.String("orderId", req.OrderID))
	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// SagaDebitPayment 錢包扣款 Try 步驟
func (ctrl *SagaController) SagaDebitPayment(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		amount := int64(req.Quantity) * req.Price

		// 1. 檢查錢包餘額是否充足
		var wallet db.Wallet
		if err := tx.Where("user_id = ?", req.UserID).First(&wallet).Error; err != nil {
			return fmt.Errorf("failed to query wallet: %w", err)
		}
		if wallet.Balance < amount {
			return errors.New("insufficient wallet balance")
		}

		// 2. 扣減錢包餘額
		res := tx.Model(&db.Wallet{}).
			Where("user_id = ? AND balance >= ?", req.UserID, amount).
			Update("balance", gorm.Expr("balance - ?", amount))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return errors.New("failed to debit balance concurrently")
		}

		// 3. 寫入錢包扣款交易流水
		txLog := &db.WalletTransaction{
			TransactionID: fmt.Sprintf("tx-%s", req.OrderID),
			UserID:        req.UserID,
			OrderID:       req.OrderID,
			Amount:        amount,
			Type:          "DEBIT",
			Status:        "SUCCESS",
			CreateTime:    time.Now(),
		}
		if err := tx.Create(txLog).Error; err != nil {
			return err
		}

		// 4. 更新訂單狀態為 PAID
		if err := tx.Model(&db.Order{}).Where("order_id = ?", req.OrderID).Update("status", "PAID").Error; err != nil {
			return fmt.Errorf("failed to update order status to PAID: %w", err)
		}

		return nil
	})

	if err != nil {
		tx.Rollback()
		zap.L().Warn("[Saga-Payment] 錢包扣款失敗，回傳 FAILURE 觸發 Saga 回滾", zap.String("orderId", req.OrderID), zap.Error(err))
		c.JSON(http.StatusConflict, gin.H{"dtm_result": dtmcli.ResultFailure})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Payment] 錢包扣款成功，回傳 SUCCESS", zap.String("orderId", req.OrderID))

	// 交易成功後，非同步清理 Redis 庫存與預留快取，保證讀端一致性
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stockKey := "{product:" + req.ProductID + "}:stock"
		reservedKey := "{product:" + req.ProductID + "}:reserved"

		// 刪除 Redis 中的舊快取，下次查詢時就會穿透到 DB 拿到最新值
		if err := ctrl.redisClient.Del(ctx, stockKey, reservedKey).Err(); err != nil {
			zap.L().Error("[Saga-Payment] 交易成功後清除 Redis 快取失敗", zap.String("productId", req.ProductID), zap.Error(err))
		} else {
			zap.L().Info("[Saga-Payment] 交易成功，已成功清除 Redis 快取", zap.String("productId", req.ProductID))
		}
	}()

	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// SagaRefundPayment 錢包扣款 Revert 步驟
func (ctrl *SagaController) SagaRefundPayment(c *gin.Context) {
	var req SagaOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	barrier, err := dtmcli.BarrierFromQuery(c.Request.URL.Query())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	tx := ctrl.db.Begin()
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	err = barrier.Call(tx.Statement.ConnPool.(*sql.Tx), func(dbTx *sql.Tx) error {
		amount := int64(req.Quantity) * req.Price

		// 1. 將金額退回錢包餘額
		res := tx.Model(&db.Wallet{}).
			Where("user_id = ?", req.UserID).
			Update("balance", gorm.Expr("balance + ?", amount))
		if res.Error != nil {
			return res.Error
		}

		// 2. 寫入退款交易流水
		txLog := &db.WalletTransaction{
			TransactionID: fmt.Sprintf("ref-%s", req.OrderID),
			UserID:        req.UserID,
			OrderID:       req.OrderID,
			Amount:        amount,
			Type:          "REFUND",
			Status:        "SUCCESS",
			CreateTime:    time.Now(),
		}
		if err := tx.Create(txLog).Error; err != nil {
			return err
		}

		// 3. 整合 Commit 9：若退款金額為 9999 元，模擬外部 Wallet 退款發生 transient 異常
		// 這時我們將退款任務轉發到 Asynq 非同步自癒重試佇列，並直接向 DTM 報告 SUCCESS，釋放 DTM 線程阻塞，實現非同步自癒補償
		if amount == 9999 {
			task, err := paymentTasks.NewRefundPaymentTask(req.OrderID, req.UserID, amount)
			if err != nil {
				return fmt.Errorf("failed to create refund task: %w", err)
			}
			// 將任務推入 Asynq 佇列
			_, err = ctrl.asynqClient.EnqueueContext(context.Background(), task)
			if err != nil {
				return fmt.Errorf("failed to enqueue refund task to asynq: %w", err)
			}
			zap.L().Warn("[Saga-Payment] 檢測到退款模擬異常金額，已將退款工作交予 Asynq 非同步重試自癒！", zap.String("orderId", req.OrderID))
		}

		return nil
	})

	if err != nil {
		tx.Rollback()
		zap.L().Error("[Saga-Payment] 退款處理失敗", zap.String("orderId", req.OrderID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	tx.Commit()
	zap.L().Info("[Saga-Payment] 退款處理成功 (補償完成)", zap.String("orderId", req.OrderID))
	c.JSON(http.StatusOK, gin.H{"dtm_result": dtmcli.ResultSuccess})
}

// reserveStockWithCache 於 Redis 快取中原子預扣可用庫存
func (ctrl *SagaController) reserveStockWithCache(ctx context.Context, productID string, quantity int) error {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	// 1. 執行 Lua 預留腳本
	res, err := orderData.ReserveScript.Run(ctx, ctrl.redisClient, []string{stockKey, reservedKey}, quantity).Result()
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
	return ctrl.loadAndRetryReserve(ctx, productID, quantity)
}

// loadAndRetryReserve 分散式鎖定從資料庫載入庫存快取並重試 Lua 預留
func (ctrl *SagaController) loadAndRetryReserve(ctx context.Context, productID string, quantity int) error {
	lockKey := "lock:product:" + productID
	mutex := ctrl.rs.NewMutex(lockKey, redsync.WithExpiry(time.Second*5))
	if err := mutex.LockContext(ctx); err != nil {
		return fmt.Errorf("failed to acquire lock for loading stock: %w", err)
	}
	defer mutex.UnlockContext(ctx)

	// 雙重檢查：再次呼叫 Lua 預留腳本
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"
	res, err := orderData.ReserveScript.Run(ctx, ctrl.redisClient, []string{stockKey, reservedKey}, quantity).Result()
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
	inv, err := ctrl.productRepo.GetStock(ctx, productID)
	if err != nil {
		// DB 亦無此商品，快取空值 "NULL" 5 分鐘防快取穿透
		_ = ctrl.redisClient.Set(ctx, stockKey, "NULL", time.Minute*5).Err()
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

	if err := ctrl.redisClient.Set(ctx, stockKey, inv.Stock, ttl).Err(); err != nil {
		return fmt.Errorf("failed to set stock cache: %w", err)
	}
	if err := ctrl.redisClient.Set(ctx, reservedKey, inv.ReservedStock, ttl).Err(); err != nil {
		return fmt.Errorf("failed to set reserved stock cache: %w", err)
	}

	zap.L().Info("[Saga-DCL-Reserve] 從 MySQL 載入庫存至快取成功",
		zap.String("productId", productID),
		zap.Int("stock", inv.Stock),
		zap.Duration("ttl", ttl),
	)

	// 再次執行 Lua 腳本
	res, err = orderData.ReserveScript.Run(ctx, ctrl.redisClient, []string{stockKey, reservedKey}, quantity).Result()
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

// releaseStockInCache 補償機制：釋放 Redis 中已預留的庫存
func (ctrl *SagaController) releaseStockInCache(ctx context.Context, productID string, quantity int) error {
	stockKey := "{product:" + productID + "}:stock"
	reservedKey := "{product:" + productID + "}:reserved"

	res, err := orderData.ReleaseScript.Run(ctx, ctrl.redisClient, []string{stockKey, reservedKey}, quantity).Result()
	if err != nil {
		zap.L().Error("failed to execute release Lua script", zap.String("productId", productID), zap.Error(err))
		return err
	}

	status := res.(int64)
	if status == 1 {
		zap.L().Info("successfully released reserved stock in cache", zap.String("productId", productID), zap.Int("quantity", quantity))
		return nil
	}

	zap.L().Warn("failed to release reserved stock in cache (insufficient reserved stock or cache expired)",
		zap.String("productId", productID),
		zap.Int64("status", status),
	)
	return nil
}
