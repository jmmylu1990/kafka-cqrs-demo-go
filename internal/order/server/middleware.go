package server

import (
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	trace "go.opentelemetry.io/otel/trace"
)

// TracingMiddleware Gin 攔截器，從 HTTP Header 提取 traceparent 並建立 Tracing Span
func TracingMiddleware(serviceName string) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 1. 提取 HTTP Header 中的 Trace Context (若無則生成新的 Trace ID)
		propagator := otel.GetTextMapPropagator()
		ctx := propagator.Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))

		// 2. 建立 Span
		tracer := otel.GetTracerProvider().Tracer(serviceName)
		spanName := c.FullPath()
		if spanName == "" {
			spanName = c.Request.URL.Path
		}
		ctx, span := tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		// 3. 把 Span 的 Trace Context 寫回 Request
		c.Request = c.Request.WithContext(ctx)

		c.Next()
	}
}
