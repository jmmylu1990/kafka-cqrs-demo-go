package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/hibiken/asynq"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	orderService "github.com/vanliou/kafka-cqrs-demo-go/internal/order/service"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// TypePaymentDeadline 定義支付超時自癒任務的類型名稱
const TypePaymentDeadline = "order:payment_deadline"

// PaymentDeadlinePayload 定義支付超時自癒任務的 Payload
type PaymentDeadlinePayload struct {
	OrderID   string `json:"orderId"`
	ProductID string `json:"productId"`
	Quantity  int    `json:"quantity"`
}

// NewPaymentDeadlineTask 建立一個新的支付超時自癒任務
func NewPaymentDeadlineTask(orderID, productID string, quantity int) (*asynq.Task, error) {
	payload, err := json.Marshal(PaymentDeadlinePayload{
		OrderID:   orderID,
		ProductID: productID,
		Quantity:  quantity,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payment deadline payload: %w", err)
	}
	// 設定最多重試 3 次，且該任務可作為延遲任務投遞
	return asynq.NewTask(TypePaymentDeadline, payload, asynq.MaxRetry(3)), nil
}

// PaymentDeadlineHandler 負責處理訂單超時自癒邏輯
type PaymentDeadlineHandler struct {
	db          *gorm.DB
	productRepo biz.ProductRepo
	orderSvc    *orderService.OrderService
	dtmServer   string
}

// NewPaymentDeadlineHandler 建立 PaymentDeadlineHandler 實體
func NewPaymentDeadlineHandler(
	database *gorm.DB,
	productRepo biz.ProductRepo,
	orderSvc *orderService.OrderService,
	dtmServer string,
) *PaymentDeadlineHandler {
	return &PaymentDeadlineHandler{
		db:          database,
		productRepo: productRepo,
		orderSvc:    orderSvc,
		dtmServer:   dtmServer,
	}
}

// ProcessTask 執行超時檢查與釋放
func (h *PaymentDeadlineHandler) ProcessTask(ctx context.Context, t *asynq.Task) error {
	var p PaymentDeadlinePayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("failed to unmarshal payload: %w", err)
	}

	zap.L().Info("[Asynq] 收到訂單支付超時檢查任務", zap.String("orderId", p.OrderID))

	// 1. 查詢訂單目前在 MySQL DB 中的狀態
	var order db.Order
	err := h.db.WithContext(ctx).Where("order_id = ?", p.OrderID).First(&order).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// 訂單不存在，可能消費延遲尚未寫入 MySQL，或是下單根本失敗
			zap.L().Warn("[Asynq] 檢查超時任務：找不到該訂單，可能未落庫成功或已失效", zap.String("orderId", p.OrderID))
			return nil
		}
		return fmt.Errorf("failed to query order: %w", err)
	}

	// 2. 如果狀態不是 PENDING_PAYMENT，代表已被處理 (例如已付款 PAID，或已取消 CANCELLED)，無需自癒
	if order.Status != "PENDING_PAYMENT" {
		zap.L().Info("[Asynq] 訂單狀態非 PENDING_PAYMENT，無需超時自癒", zap.String("orderId", p.OrderID), zap.String("status", order.Status))
		return nil
	}

	zap.L().Warn("[Asynq] 訂單逾時未付款，觸發超時自癒處理", zap.String("orderId", p.OrderID))

	// 3. 判斷是否為 Saga 訂單 (以 "saga-order-" 開頭作為識別)
	isSaga := len(p.OrderID) >= 11 && p.OrderID[:11] == "saga-order-"

	if isSaga {
		zap.L().Info("[Asynq] 檢測到為 Saga 訂單，將向 DTM 發起 Abort 協調", zap.String("orderId", p.OrderID))
		// 呼叫 DTM server 的 abort 介面，DTM 會自動協調並呼叫對應的 Revert 步驟
		// 路由: POST /api/dtmsvr/abort
		// 參數: {"gid": p.OrderID, "trans_type": "saga"}
		reqPayload := map[string]string{
			"gid":        p.OrderID,
			"trans_type": "saga",
		}
		jsonReq, err := json.Marshal(reqPayload)
		if err != nil {
			return fmt.Errorf("failed to marshal abort payload: %w", err)
		}

		abortURL := fmt.Sprintf("%s/abort", h.dtmServer)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, abortURL, bytes.NewBuffer(jsonReq))
		if err != nil {
			return fmt.Errorf("failed to create http request for dtm abort: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")

		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("failed to call dtm abort API: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("dtm abort API returned status code: %d", resp.StatusCode)
		}

		zap.L().Info("[Asynq] 已成功通知 DTM 進行 Saga 交易 Abort", zap.String("orderId", p.OrderID))
	} else {
		// 傳統訂單自癒處理
		zap.L().Info("[Asynq] 檢測到為傳統訂單，進行本地事務自癒與快取釋放", zap.String("orderId", p.OrderID))

		// 使用本地事務更新訂單狀態為 CANCELLED，並退回可用庫存
		err = h.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// 更新訂單狀態
			res := tx.Model(&db.Order{}).
				Where("order_id = ? AND status = ?", p.OrderID, "PENDING_PAYMENT").
				Updates(map[string]interface{}{
					"status":        "CANCELLED",
					"cancel_reason": "Payment timeout (Asynq delay queue cancellation)",
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return errors.New("order status changed concurrently")
			}

			// 釋放 DB 庫存：減少預留庫存，增加可用庫存
			resInv := tx.Model(&db.Inventory{}).
				Where("product_id = ? AND reserved_stock >= ?", p.ProductID, p.Quantity).
				Updates(map[string]interface{}{
					"stock":          gorm.Expr("stock + ?", p.Quantity),
					"reserved_stock": gorm.Expr("reserved_stock - ?", p.Quantity),
				})
			if resInv.Error != nil {
				return resInv.Error
			}
			if resInv.RowsAffected == 0 {
				return errors.New("insufficient reserved stock in DB to release")
			}

			// 更新庫存預留明細紀錄為 RELEASED
			err = tx.Model(&db.StockReservation{}).
				Where("order_id = ? AND product_id = ?", p.OrderID, p.ProductID).
				Updates(map[string]interface{}{
					"status":      "RELEASED",
					"update_time": time.Now(),
				}).Error
			if err != nil {
				return err
			}

			return nil
		})

		if err != nil {
			return fmt.Errorf("failed to execute local transaction self-healing: %w", err)
		}

		// 釋放 Redis 快取預扣庫存
		if err := h.orderSvc.ReleaseStockInCache(ctx, p.ProductID, p.Quantity); err != nil {
			zap.L().Error("[Asynq] 傳統訂單超時自癒：釋放快取預留庫存失敗",
				zap.String("orderId", p.OrderID),
				zap.String("productId", p.ProductID),
				zap.Error(err),
			)
		} else {
			zap.L().Info("[Asynq] 傳統訂單超時自癒：成功釋放快取庫存",
				zap.String("orderId", p.OrderID),
				zap.String("productId", p.ProductID),
			)
		}
	}

	return nil
}
