package controller

import (
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/service"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/payment/tasks"
)

type OrderController struct {
	orderSvc    *service.OrderService
	asynqClient *asynq.Client
}

// NewOrderController 建立訂單 HTTP 控制器
func NewOrderController(orderSvc *service.OrderService, asynqClient *asynq.Client) *OrderController {
	return &OrderController{
		orderSvc:    orderSvc,
		asynqClient: asynqClient,
	}
}

// CreateOrder 接收 JSON 請求並委派給 Service 執行下單
func (ctrl *OrderController) CreateOrder(c *gin.Context) {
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

	c.JSON(http.StatusOK, resp)
}

// GetOrder 查詢單筆訂單詳情
func (ctrl *OrderController) GetOrder(c *gin.Context) {
	orderID := c.Param("id")
	if orderID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing order id"})
		return
	}

	order, err := ctrl.orderSvc.GetOrder(c.Request.Context(), orderID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, order)
}

// GetProductStock 查詢商品目前可用庫存
func (ctrl *OrderController) GetProductStock(c *gin.Context) {
	productID := c.Param("id")
	if productID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing product id"})
		return
	}

	stockResp, err := ctrl.orderSvc.GetProductStock(c.Request.Context(), productID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, stockResp)
}

// RefundTestRequest 測試退款請求結構體
type RefundTestRequest struct {
	OrderID string `json:"orderId" binding:"required"`
	UserID  string `json:"userId" binding:"required"`
	Amount  int64  `json:"amount" binding:"required,gt=0"`
}

// RefundTest 測試發送非同步退款任務至 Asynq 佇列
func (ctrl *OrderController) RefundTest(c *gin.Context) {
	var req RefundTestRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	task, err := tasks.NewRefundPaymentTask(req.OrderID, req.UserID, req.Amount)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to create task: %v", err)})
		return
	}

	// 投遞任務至 Redis 中的 Asynq 佇列
	info, err := ctrl.asynqClient.EnqueueContext(c.Request.Context(), task)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to enqueue task: %v", err)})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"message": "refund task successfully enqueued!",
		"taskId":  info.ID,
		"queue":   info.Queue,
	})
}
