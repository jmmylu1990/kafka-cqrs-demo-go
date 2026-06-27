package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// PayOrderEventDriven 執行本地錢包扣款，並原子雙寫「支付成功事件」至 Outbox 發件箱 (事件驅動 Flow 3)
func (s *OrderService) PayOrderEventDriven(ctx context.Context, orderID string, userID string) error {
	// 1. 查詢訂單，驗證狀態是否為待支付 PENDING_PAYMENT
	order, err := s.orderRepo.FindByID(ctx, orderID)
	if err != nil {
		return fmt.Errorf("failed to find order: %w", err)
	}

	if order.UserID != userID {
		return errors.New("order user mismatch")
	}

	if order.Status != "PENDING_PAYMENT" {
		return fmt.Errorf("invalid order status for payment: %s", order.Status)
	}

	amount := int64(order.Quantity) * order.Price

	// 2. 開啟本地資料庫交易進行錢包扣款與雙寫發件箱
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 2.1 悲觀鎖查詢錢包餘額
		var wallet db.Wallet
		if err := tx.Set("gorm:query_option", "FOR UPDATE").Where("user_id = ?", userID).First(&wallet).Error; err != nil {
			return fmt.Errorf("failed to query wallet: %w", err)
		}

		if wallet.Balance < amount {
			return errors.New("insufficient wallet balance")
		}

		// 2.2 扣除錢包餘額
		res := tx.Model(&db.Wallet{}).
			Where("user_id = ? AND balance >= ?", userID, amount).
			Update("balance", gorm.Expr("balance - ?", amount))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return errors.New("failed to debit balance due to concurrent updates")
		}

		// 2.3 記錄扣款流水
		txLog := &db.WalletTransaction{
			TransactionID: fmt.Sprintf("pay-ed-%s", orderID),
			UserID:        userID,
			OrderID:       orderID,
			Amount:        amount,
			Type:          "DEBIT",
			Status:        "SUCCESS",
			CreateTime:    time.Now(),
		}
		if err := tx.Create(txLog).Error; err != nil {
			return fmt.Errorf("failed to write wallet transaction log: %w", err)
		}

		// 2.4 構建 PaymentSuccessEvent
		payEvent := &biz.PaymentSuccessEvent{
			OrderID:     orderID,
			ProductID:   order.ProductID,
			Quantity:    order.Quantity,
			Price:       order.Price,
			UserID:      userID,
			Timestamp:   time.Now(),
			Traceparent: telemetry.InjectTraceparent(ctx),
		}

		payEventBytes, err := json.Marshal(payEvent)
		if err != nil {
			return fmt.Errorf("failed to marshal payment success event: %w", err)
		}

		// 2.5 寫入本地發件箱 (Topic 為 "payment-events")
		outbox := &db.Outbox{
			ID:           "pay-" + orderID,
			Topic:        "payment-events",
			MessageKey:   order.ProductID, // 以 productID 作為 MessageKey 保證同商品的順序處理
			Payload:      string(payEventBytes),
			Status:       "PENDING",
			RetryCount:   0,
			ErrorMessage: "",
			CreateTime:   time.Now(),
			UpdateTime:   time.Now(),
		}

		if err := tx.Create(outbox).Error; err != nil {
			return fmt.Errorf("failed to write outbox event: %w", err)
		}

		return nil
	})

	if err != nil {
		zap.L().Warn("[EventDriven-Pay] 錢包付款失敗，本地事務已回滾", zap.String("orderId", orderID), zap.Error(err))
		telemetry.OrderPaidTotal.WithLabelValues("failure").Inc()
		return err
	}

	zap.L().Info("[EventDriven-Pay] 錢包付款成功，本地事務已提交且已雙寫發件箱", zap.String("orderId", orderID))
	telemetry.OrderPaidTotal.WithLabelValues("success").Inc()
	return nil
}

// ProcessPaymentSuccess 異步消費付款成功事件：更新訂單狀態為 PAID，並扣除 reserved_stock (最終一致性 Flow 3)
func (s *OrderService) ProcessPaymentSuccess(ctx context.Context, event *biz.PaymentSuccessEvent) error {
	redisKey := "processed:payment:" + event.OrderID

	// 1. 嘗試搶佔處理權 (NX = Not Exist, EX = Expire 30s)
	success, err := s.redisClient.SetNX(ctx, redisKey, "processing", 30*time.Second).Result()
	if err != nil {
		zap.L().Warn("[Service-Deduplicate] failed to access redis for payment success, fallback to DB direct query", zap.Error(err))
		// Redis 異常時，降級為直接查詢 DB 進行冪等檢查
		order, errDB := s.orderRepo.FindByID(ctx, event.OrderID)
		if errDB == nil && order.Status == "PAID" {
			zap.L().Info("[Service-Deduplicate] DB 查詢訂單已是 PAID 狀態，直接跳過", zap.String("orderId", event.OrderID))
			return nil
		}
	} else if !success {
		// Key 已存在，獲取當前狀態
		status, err := s.redisClient.Get(ctx, redisKey).Result()
		if err == nil && status == "processed" {
			zap.L().Info("[Service-Deduplicate] 檢測到重複付款事件，訂單已更新為 PAID，直接跳過", zap.String("orderId", event.OrderID))
			return nil
		}
		return fmt.Errorf("payment success is being processed concurrently by another worker")
	}

	// 確保失敗時清理 Redis Key，讓重試機制能再次嘗試
	var processSuccess bool
	defer func() {
		if !processSuccess {
			s.redisClient.Del(ctx, redisKey)
		}
	}()

	// 2. 查詢訂單，驗證當前狀態
	order, err := s.orderRepo.FindByID(ctx, event.OrderID)
	if err != nil {
		return fmt.Errorf("failed to query order: %w", err)
	}

	// 冪等性處理：若已是 PAID，則直接回傳成功
	if order.Status == "PAID" {
		zap.L().Info("[EventDriven-ProcessPay] 訂單已是 PAID 狀態，忽略重複處理", zap.String("orderId", event.OrderID))
		s.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
		processSuccess = true
		return nil
	}

	if order.Status != "PENDING_PAYMENT" {
		return fmt.Errorf("order status is not PENDING_PAYMENT, cannot pay: %s", order.Status)
	}

	// 2.1 更新訂單狀態為 PAID
	if err := s.orderRepo.UpdateStatus(ctx, event.OrderID, "PAID", ""); err != nil {
		if strings.Contains(err.Error(), "Duplicate entry") || strings.Contains(err.Error(), "1062") {
			s.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
			processSuccess = true
			return nil
		}
		return fmt.Errorf("failed to update order status: %w", err)
	}

	// 2.2 確認扣減預留庫存，將預留庫存扣減，並更新庫存預留明細為 COMPLETED
	if err := s.productRepo.ConfirmReservedStockSync(ctx, event.ProductID, event.Quantity, event.OrderID); err != nil {
		if strings.Contains(err.Error(), "Duplicate entry") || strings.Contains(err.Error(), "1062") {
			s.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
			processSuccess = true
			return nil
		}
		return fmt.Errorf("failed to confirm reserved stock: %w", err)
	}

	zap.L().Info("[EventDriven-ProcessPay] 訂單已成功更新為 PAID，且 DB 預留庫存已扣減完成", zap.String("orderId", event.OrderID))

	// 3. 交易成功後，非同步清理 Redis 中的訂單、庫存與預留快取，保證讀端一致性
	go func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		orderKey := "order:" + event.OrderID
		stockKey := "{product:" + event.ProductID + "}:stock"
		reservedKey := "{product:" + event.ProductID + "}:reserved"

		if err := s.redisClient.Del(cleanupCtx, orderKey, stockKey, reservedKey).Err(); err != nil {
			zap.L().Error("[EventDriven-ProcessPay] 清除 Redis 快取失敗", zap.String("orderId", event.OrderID), zap.Error(err))
		} else {
			zap.L().Info("[EventDriven-ProcessPay] 成功清除 Redis 相關快取", zap.String("orderId", event.OrderID))
		}
	}()

	s.redisClient.Set(ctx, redisKey, "processed", 24*time.Hour)
	processSuccess = true
	return nil
}
