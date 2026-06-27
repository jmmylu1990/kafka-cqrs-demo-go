package server

import (
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/controller"
)

// InitHTTPServer 初始化 Gin HTTP 伺服器並註冊路由 (只做路由註冊與分流)
func InitHTTPServer(
	orderCtrl *controller.OrderController,
	sagaCtrl *controller.SagaController,
	dlqCtrl *controller.DlqController,
) *gin.Engine {
	router := gin.Default()
	router.Use(MetricsMiddleware())
	router.Use(TracingMiddleware("order-service"))

	// 暴露 Prometheus 監控指標拉取接口
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// 註冊 API 路由組，全權委派給 Controller 層
	api := router.Group("/api")
	{
		// 傳統訂單 API
		api.POST("/orders", orderCtrl.CreateOrder)
		api.GET("/orders/:id", orderCtrl.GetOrder)
		api.GET("/products/:id/stock", orderCtrl.GetProductStock)
		api.POST("/payment/refund-test", orderCtrl.RefundTest) // 臨時測試 API

		// 事件驅動訂單 API (Flow 3)
		api.POST("/orders/event-driven", orderCtrl.CreateOrderEventDriven)
		api.POST("/payments/pay", orderCtrl.PayOrderEventDriven)

		// DTM Saga 分散式交易 API
		api.POST("/orders/saga", sagaCtrl.CreateOrderSaga) // 發起 Saga 結帳

		// Saga 子事務屏障 (Barrier) 各步驟 API
		api.POST("/saga/inventory/reserve", sagaCtrl.SagaReserveStock)
		api.POST("/saga/inventory/cancel-reserve", sagaCtrl.SagaCancelReserveStock)

		api.POST("/saga/order/create", sagaCtrl.SagaCreateOrder)
		api.POST("/saga/order/cancel-order", sagaCtrl.SagaCancelOrder)

		api.POST("/saga/payment/debit", sagaCtrl.SagaDebitPayment)
		api.POST("/saga/payment/refund", sagaCtrl.SagaRefundPayment)

		// 死信佇列 DLQ 重處理 API
		api.POST("/dlq/reprocess", dlqCtrl.ReprocessDlqMessage)
		api.POST("/test/toggle-dlq", dlqCtrl.ToggleMockDlqFail)
	}

	return router
}
