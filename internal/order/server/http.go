package server

import (
	"github.com/gin-gonic/gin"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/controller"
)

// InitHTTPServer 初始化 Gin HTTP 伺服器並註冊路由 (只做路由註冊與分流)
func InitHTTPServer(orderCtrl *controller.OrderController) *gin.Engine {
	router := gin.Default()

	// 註冊 API 路由組，全權委派給 Controller 層
	api := router.Group("/api")
	{
		api.POST("/orders", orderCtrl.CreateOrder)
		api.GET("/orders/:id", orderCtrl.GetOrder)
		api.GET("/products/:id/stock", orderCtrl.GetProductStock)
		api.POST("/payment/refund-test", orderCtrl.RefundTest) // 臨時測試 API
	}

	return router
}
