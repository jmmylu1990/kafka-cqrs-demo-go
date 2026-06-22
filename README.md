# High-Concurrency Event-Driven CQRS Order System (Go Version)

本專案是從原有的 Java `kafka-cqrs-demo` 專案重構而來的 Go 語言版本。

專案旨在實現高併發、事件驅動的 CQRS 架構與 Saga 分散式事務控制。為了向面試官展示漸進式重構的過程，本專案將採用演進式開發，逐步引入 ORM、快取防護、Kafka 非同步同步及 DTM Saga。

目前專案處於**第五階段：singleflight 單機併發合併優化**。

---

## 當前技術棧

* **語言與運行環境**：Go (1.25+)
* **網頁核心框架**：Gin (HTTP RESTful API)
* **資料持久化**：MySQL (GORM)
* **快取與高併發防護**：
  * Redis (go-redis) + Redsync 分散式鎖 (DCL 防擊穿、空值防穿透)
  * Go 標準庫 `singleflight` (單機併發請求合併)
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
    │   ├── log         # Zap 全域日誌配置
    │   └── redis       # Redis 客戶端連線池與 Redsync 分散式鎖
    └── order           # 訂單領域模組 (Controller-Service-Repository 結構)
        ├── biz         # 業務介面與 DTO 結構定義 (DIP)
        ├── controller  # HTTP 控制器 (處理請求與 JSON 回應)
        ├── data        # GORM 資料庫操作實作 (Repository)
        ├── server      # Gin HTTP 路由設定
        └── service     # 訂單與庫存核心業務邏輯 (支援 Cache-Aside 與 singleflight)
```

---

## 本地開發與快速啟動

### 1. 啟動基礎設施 (MySQL & Redis)
確保 MySQL (3307 埠) 與 Redis (6379 埠) 容器已正常運行：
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

## API 測試與快取驗證流程 (當前快取防護模式)

### 1. 查詢商品庫存 (首問 - 觸發快取未命中與 DCL 資料庫加載)
當 Redis 中尚無此商品快取時，首次查詢會觸發 DCL (Double-Checked Locking) 機制，利用 Redsync 獲取分佈式鎖，並穿透查詢 MySQL：
```bash
curl -i http://localhost:8081/api/products/PROD-001/stock
```
*控制台會輸出：`[DCL] Redis 快取未命中且已獲取鎖，嘗試從 MySQL 查詢商品庫存`*

### 2. 重複查詢商品庫存 (快取命中)
再次執行查詢，此時資料直接從 Redis 快取返回，不會再穿透查詢資料庫，且不輸出任何 MySQL 查詢日誌：
```bash
curl -i http://localhost:8081/api/products/PROD-001/stock
```
*預期：超快返回 `"stock": 90` 數據，此時不印出任何 DCL 日誌*

### 3. 惡意查詢不存在商品 (驗證防快取穿透)
向 API 發送查詢不存在的商品 ID：
```bash
curl -i http://localhost:8081/api/products/NON-EXISTENT/stock
```
*首次查詢：會穿透查詢資料庫，發現無此資料後在 Redis 中寫入 `"NULL"` 快取並設定短效 5 分鐘 TTL。*
*再次查詢：會立刻觸發空值攔截，直接返回 `{"error":"product not found (cached)"}`，成功防禦快取穿透攻擊。*

### 4. 驗證單機併發請求合併 (singleflight)
在高併發場景下，若多個協程同時請求同一個快取未命中的 Key：
您可以使用專案內的併發測試腳本：
```bash
# 同時對 PROD-001 發起 5 個併發查詢
bash scratch/test_concurrency.sh
```
*控制台會輸出類似以下的日誌，顯示 5 個請求被 `singleflight` 合併為 1 次分散式鎖與資料庫查詢，其餘 4 個請求直接共享成果返回：*
```text
INFO service/order.go:207 [DCL-Singleflight] 本機商品庫存併發合併成功，僅單個協程搶分散式鎖並查詢 MySQL {"productId": "PROD-001"}
INFO service/order.go:222 [DCL] 從 MySQL 讀取成功並已回寫 Redis 快取 {"productId": "PROD-001", "ttl": 1800}
INFO service/order.go:237 [Singleflight] 商品庫存查詢成功共享了其他協程的結果 (無查資料庫與加鎖開銷) {"productId": "PROD-001"}
INFO service/order.go:237 [Singleflight] 商品庫存查詢成功共享了其他協程的結果 (無查資料庫與加鎖開銷) {"productId": "PROD-001"}
INFO service/order.go:237 [Singleflight] 商品庫存查詢成功共享了其他協程的結果 (無查資料庫與加鎖開銷) {"productId": "PROD-001"}
INFO service/order.go:237 [Singleflight] 商品庫存查詢成功共享了其他協程的結果 (無查資料庫與加鎖開銷) {"productId": "PROD-001"}
```
