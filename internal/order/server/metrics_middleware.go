package server

import (
	"fmt"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
)

// MetricsMiddleware 統計 HTTP 請求量與 API 延遲指標的中介軟體
func MetricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		duration := time.Since(start).Seconds()

		status := fmt.Sprintf("%d", c.Writer.Status())
		method := c.Request.Method
		path := c.FullPath()
		if path == "" {
			path = c.Request.URL.Path
		}

		// 跳過 metrics 接口自身的統計，以防指標膨脹
		if path == "/metrics" {
			return
		}

		telemetry.HttpRequestsTotal.WithLabelValues(status, method, path).Inc()
		telemetry.HttpDurationSeconds.WithLabelValues(path).Observe(duration)
	}
}
