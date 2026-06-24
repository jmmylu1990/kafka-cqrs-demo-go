package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/hibiken/asynq"
	"go.uber.org/zap"
)

// TypeRefundPayment 定義退款任務的類型名稱
const TypeRefundPayment = "payment:refund"

// RefundPayload 定義退款任務的 Payload 結構體
type RefundPayload struct {
	OrderID string `json:"orderId"`
	UserID  string `json:"userId"`
	Amount  int64  `json:"amount"`
}

// NewRefundPaymentTask 建立一個新的退款任務
func NewRefundPaymentTask(orderID, userID string, amount int64) (*asynq.Task, error) {
	payload, err := json.Marshal(RefundPayload{
		OrderID: orderID,
		UserID:  userID,
		Amount:  amount,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal refund payload: %w", err)
	}

	// 限制最多重試 3 次
	return asynq.NewTask(TypeRefundPayment, payload, asynq.MaxRetry(3)), nil
}

// HandleRefundPaymentTask 處理退款任務 (Asynq Handler)
func HandleRefundPaymentTask(ctx context.Context, t *asynq.Task) error {
	var p RefundPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("failed to unmarshal task payload: %w", err)
	}

	zap.L().Info("[Asynq] 開始處理金流退款任務",
		zap.String("orderId", p.OrderID),
		zap.String("userId", p.UserID),
		zap.Int64("amount", p.Amount),
	)

	// 模擬呼叫外部 Wallet API (ACL 金流防腐層)
	if err := mockExternalWalletRefund(p.OrderID, p.UserID, p.Amount); err != nil {
		zap.L().Error("[Asynq] 模擬金流退款失敗，準備觸發指數退避自動重試",
			zap.String("orderId", p.OrderID),
			zap.Error(err),
		)
		return err // 傳回 error 會使 Asynq 進入重試隊列
	}

	zap.L().Info("[Asynq] 模擬金流退款處理成功！", zap.String("orderId", p.OrderID))
	return nil
}

// mockExternalWalletRefund 模擬外部金流退款 API 呼叫
func mockExternalWalletRefund(orderID, userID string, amount int64) error {
	// 如果退款金額是 9999，模擬連線超時錯誤 (可用於測試指數退避重試)
	if amount == 9999 {
		return errors.New("wallet service connection timeout (mock transient network error)")
	}
	return nil
}
