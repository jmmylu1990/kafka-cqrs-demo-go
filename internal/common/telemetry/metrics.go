package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// HttpRequestsTotal 記錄 HTTP 請求總數與狀態碼分佈
	HttpRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "order_http_requests_total",
			Help: "HTTP 請求總數，依據狀態碼、請求方法與路徑進行分組",
		},
		[]string{"code", "method", "path"},
	)

	// HttpDurationSeconds 記錄 HTTP 請求延遲分佈 (分組為路徑)
	HttpDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "order_http_duration_seconds",
			Help:    "HTTP 請求的延遲時間 (秒)",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0},
		},
		[]string{"path"},
	)

	// OrderCreatedTotal 記錄訂單建立總數 (包含成功與失敗)
	OrderCreatedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "order_created_total",
			Help: "建立訂單的總次數，區分成功與失敗",
		},
		[]string{"status"}, // success, failure
	)

	// OrderPaidTotal 記錄訂單付款總數 (包含成功與失敗)
	OrderPaidTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "order_paid_total",
			Help: "訂單付款的總次數，區分成功與失敗",
		},
		[]string{"status"}, // success, failure
	)

	// OutboxProcessedTotal 記錄可靠發件箱 Outbox 事件發送總數 (包含成功與失敗)
	OutboxProcessedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "order_outbox_processed_total",
			Help: "可靠發件箱事件處理總數，區分成功與失敗",
		},
		[]string{"status"}, // success, failure
	)
)
