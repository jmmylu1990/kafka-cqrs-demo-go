package controller

import (
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	orderTasks "github.com/vanliou/kafka-cqrs-demo-go/internal/order/tasks"
)

// CreateOrderEventDriven 接收 JSON 請求並委派給 Service 執行下單 (事件驅動 Flow 3)
func (ctrl *OrderController) CreateOrderEventDriven(c *gin.Context) {
	var req biz.CreateOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	resp, err := ctrl.orderSvc.CreateOrder(c.Request.Context(), &req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 投遞延遲任務以處理支付超時 (正式為 15 分鐘，測試商品為 10 秒)
	delay := 15 * time.Minute
	if req.ProductID == "PROD-002" || req.ProductID == "PROD-TIMEOUT" {
		delay = 10 * time.Second
		fmt.Printf("[EventDriven-Order] Enqueuing payment deadline task with 10s delay for test product: %s\n", resp.OrderID)
	}

	task, err := orderTasks.NewPaymentDeadlineTask(resp.OrderID, req.ProductID, req.Quantity)
	if err != nil {
		fmt.Printf("[EventDriven-Order] Failed to create payment deadline task: %v\n", err)
	} else {
		_, err = ctrl.asynqClient.EnqueueContext(c.Request.Context(), task, asynq.ProcessIn(delay))
		if err != nil {
			fmt.Printf("[EventDriven-Order] Failed to enqueue payment deadline task: %v\n", err)
		} else {
			fmt.Printf("[EventDriven-Order] Successfully enqueued payment deadline task for order: %s, delay: %v\n", resp.OrderID, delay)
		}
	}

	c.JSON(http.StatusOK, resp)
}

// EventDrivenPayRequest 支付請求結構體
type EventDrivenPayRequest struct {
	OrderID string `json:"orderId" binding:"required"`
	UserID  string `json:"userId" binding:"required"`
}

// PayOrderEventDriven 錢包付款 API (事件驅動 Flow 3)
func (ctrl *OrderController) PayOrderEventDriven(c *gin.Context) {
	var req EventDrivenPayRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	err := ctrl.orderSvc.PayOrderEventDriven(c.Request.Context(), req.OrderID, req.UserID)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"message": "付款處理中，將非同步更新訂單狀態",
		"orderId": req.OrderID,
	})
}
