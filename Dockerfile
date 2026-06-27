# 階段一：構建階段
FROM golang:1.20-alpine AS builder

WORKDIR /app

# 複製依賴檔並下載
COPY go.mod go.sum ./
RUN go mod download

# 複製原始碼
COPY . .

# 編譯 Go 程式
RUN CGO_ENABLED=0 GOOS=linux go build -o order-service cmd/order-service/main.go

# 階段二：運行階段
FROM alpine:latest

WORKDIR /app

# 安裝 curl 與 netcat (用於健康檢查與除錯)
RUN apk --no-cache add curl netcat-openbsd

# 從構建階段複製編譯好的執行檔
COPY --from=builder /app/order-service .

# 暴露服務埠
EXPOSE 8081

# 啟動命令
ENTRYPOINT ["./order-service"]
