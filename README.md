# High-Concurrency Event-Driven CQRS Order System (Go Version)

本專案是從原有的 Java `kafka-cqrs-demo` 專案重構而來的 Go 語言版本。

專案旨在實現高併發、事件驅動的 CQRS 架構與 Saga 分散式事務控制。為了向面試官展示漸進式重構的過程，本專案將採用演進式開發，逐步引入 ORM、快取防護、Kafka 非同步同步及 DTM Saga。

目前專案處於**第三階段：MVC 基礎 Gin REST API 實現 (同步 MySQL CRUD)**。

---

## 當前技術棧

* **語言與運行環境**：Go (1.25+)
* **網頁核心框架**：Gin (HTTP RESTful API)
* **資料持久化**：MySQL (GORM)
* **組態設定管理**：Viper
* **結構化日誌**：Zap Logger

---

## 專案目錄結構 (當前)

```text
.
├── cmd
│   ├── db-seed         # 資料庫自動遷移與種子資料批次預熱入口
│   └── order-service   # 訂單微服務主入口
├── configs             # 組態設定目錄 (YAML)
├── go.mod
├── go.sum
└── internal
    ├── common          # 通用模組
    │   ├── config      # Viper 參數載入器
    │   ├── db          # MySQL GORM 連線與資料模型定義
    │   └── log         # Zap 全域日誌配置
    └── order           # 訂單領域模組 (當前使用 Controller-Service-Repository 結構)
        ├── biz         # 業務介面與 DTO 結構定義 (DIP)
        ├── controller  # HTTP 控制器 (處理請求綁定與 JSON 回應)
        ├── data        # GORM 資料庫操作實作 (Repository)
        ├── server      # Gin HTTP 路由設定
        └── service     # 訂單與庫存核心業務邏輯 (Service)
```

---

## 本地開發與快速啟動

### 1. 啟動基礎設施 (MySQL)
確保 MySQL 容器已正常運行在 `3307` 埠口：
```bash
docker compose up -d
```

### 2. 初始化與播種資料庫 (Seed)
執行以下指令會重置 MySQL 所有資料表，重建表格結構，並以批次寫入方式寫入初始商品庫存與使用者錢包：
```bash
go run cmd/db-seed/main.go
```

### 3. 啟動訂單服務 (HTTPServer)
```bash
go run cmd/order-service/main.go
```
啟動後服務將監聽在 `http://localhost:8081`。

---

## API 測試流程 (當前同步 CRUD 模式)

### 1. 查詢商品初始可用庫存
```bash
curl -i http://localhost:8081/api/products/PROD-001/stock
```
*預期：`stock: 100`, `reservedStock: 0`*

### 2. 建立新訂單 (同步扣減庫存)
```bash
curl -i -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "PROD-001",
    "quantity": 2,
    "price": 100,
    "userId": "USER-001"
  }'
```
*預期：返回 `"status": "PENDING_PAYMENT"` 及自動生成的 `"orderId"`*

### 3. 再次查詢庫存 (驗證庫存已被同步扣減)
```bash
curl -i http://localhost:8081/api/products/PROD-001/stock
```
*預期：`stock: 98`, `reservedStock: 0` (同步模式下直接扣除可用庫存，無預留狀態)*

### 4. 查詢訂單詳情
請將 `<ORDER_ID>` 替換為步驟 2 中獲得的 UUID：
```bash
curl -i http://localhost:8081/api/orders/<ORDER_ID>
```
*預期：返回包含商品、價格、購買數量、建立時間與 `status: "PENDING_PAYMENT"` 的訂單完整 JSON 資料*
