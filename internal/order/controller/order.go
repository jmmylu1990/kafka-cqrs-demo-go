package controller

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/service"
)

type OrderController struct {
	orderSvc *service.OrderService
}

// NewOrderController 建立訂單 HTTP 控制器
func NewOrderController(orderSvc *service.OrderService) *OrderController {
	return &OrderController{orderSvc: orderSvc}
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
