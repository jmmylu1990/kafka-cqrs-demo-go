# 高併發事件驅動 CQRS 與分散式交易訂單系統 (Go 版本)

本專案是將原有的 Java `kafka-cqrs-demo` 專案完整且高品質地移植 to Go 語言（`kafka-cqrs-demo-go`），並引入 Go 語言的高併發協程特性、豐富的快取保護（DCL、singleflight 超時安全閥）以及生產級的可靠性、分散式交易（DTM Saga）與全鏈路追蹤可觀測性（OpenTelemetry）。


---

## 核心技術棧

* **語言與運行環境**：Go (1.20+)
* **網頁核心框架**：Gin (HTTP RESTful API)
* **資料持久化**：MySQL (GORM)
* **快取與高併發防護**：
  * Redis (go-redis) + Redsync 分散式鎖
  * 庫存原子預扣：**Redis Lua 腳本預載入 (ScriptLoad)**
  * 快取防護：DCL (Double-Checked Locking) 防擊穿、空值快取防穿透
  * 併發合併：Go 標準庫 `singleflight.DoChan` + **2 秒超時安全閥**
  * 活躍防護：**「活躍商品標記法 (Active Tag)」** 排除對帳競態
* **分佈式任務與非同步重試**：
  * **Asynq (基於 Redis 的分佈式任務佇列)**：實現 15 分鐘未付款超時自癒、退款指數退避 (Exponential Backoff) 自動重試
* **事件驅動與可靠訊息**：
  * **Kafka (kafka-go)**：異步同步落庫 (CQRS)，**分區路由優化 (Key-based Partitioning)** 消除資料庫行鎖競爭
  * **可靠發件箱模式 (Outbox Pattern)**：本地事務雙寫，確保訊息 **At-Least-Once Delivery**
  * **容錯機制**：消費失敗重試與死信佇列 (DLQ) 落庫及手動一鍵重處理 API
* **極致效能優化 (本階段新增)**：
  * **發件箱掃描水平分流 (Sharding)**：採用 MySQL 原生 `CRC32(id) % count = index` 餘數演算法，支援多個發送器實例並行發送且資料互斥，免去分散式鎖排隊瓶頸。
  * **Outbox 管道化批次處理 (Pipelining)**：實作批次撈取、Kafka 批次發送 (WriteMessages) 與 GORM 批次更新 (`BulkUpdateStatus`)，降低 99% 的資料庫連線負荷，失敗時採用 CASE WHEN 原子累加與狀態轉移。
  * **消費端 Redis 快取去重**：利用 Redis `SETNX` 阻擋短時間內的重複消費，大幅釋放 MySQL 壓力，並徹底消除重複消費導致的死信佇列 (DLQ) 誤判。
  * **Kafka 分區擴展**：將主要主題分區數從 1 擴展至 3，大幅提升消費吞吐量。
* **可觀測性**：
  * **OpenTelemetry (OTEL)**：跨 HTTP 與 Kafka 傳播 `traceparent` (W3C Context)，實現分散式全鏈路追蹤
  * **Jaeger**：鏈路追蹤可視化
* **組態設定管理**：Viper
* **結構化日誌**：Zap Logger

---

## 專案目錄結構

```text
.
├── cmd
│   ├── db-seed         # 資料庫自動遷移與種子資料預熱入口
│   └── order-service   # 訂單微服務主入口 (API、Asynq Worker、Kafka 消費者與排程)
├── configs             # 組態設定目錄 (YAML)
├── deploy              # 部署描述目錄
│   └── k8s             # Kubernetes 宣告式部署資源清單
├── Dockerfile          # 訂單微服務多階段建置 Dockerfile
├── docker-compose.yml  # 本地基礎設施容器設定
├── go.mod
├── go.sum
├── internal
│   ├── common          # 通用相依模組
│   │   ├── config      # Viper 參數載入器
│   │   ├── db          # MySQL GORM 連線與資料模型定義
│   │   ├── log         # Zap 全域日誌配置
│   │   ├── redis       # Redis 客戶端連線與 Redsync 分散式鎖
│   │   ├── asynq       # Asynq Redis Client/Server 配置
│   │   └── telemetry   # OpenTelemetry 追蹤與 Jaeger 設定
│   ├── order           # 訂單領域模組 (Controller-Service-Repository)
│   │   ├── biz         # 業務介面與 DTO 結構定義 (DIP - 依賴反轉原則)
│   │   ├── controller  # HTTP 控制器 (訂單 API、Saga Barrier API 與 DLQ Reprocess)
│   │   ├── data        # GORM & Redis 腳本操作實作 (Repository)
│   │   ├── scheduler   # 背景排程器 (Outbox 發送器、定時庫存對帳自癒排程)
│   │   ├── server      # Gin HTTP 路由設定、Kafka 消費者 (consumer.go)
│   │   ├── service     # 訂單與庫存核心業務邏輯 (支援 Cache-Aside、singleflight、活躍標記)
│   │   └── tasks       # Asynq 背景任務 (Payment Deadline)
│   └── payment         # 金流領域模組
│       └── tasks       # Asynq 金流退款任務 (Refund Backoff)
│   └── scratch         # 測試與實驗用腳本目錄
```

---

## 傳統下單與非同步落庫資料流

本專案的核心高併發主線（傳統下單與非同步落庫）資料流架構如下，分為同步 API 下單與背景非同步落庫兩個主要階段：

```text
【階段 A：同步 API 下單（快取預扣，毫秒回傳）】
  用戶點擊下單 (JSON)
       │
       ▼
  1. [HTTP Controller] -> 解析並驗證 JSON 資料 (c.ShouldBindJSON)
       │
       ▼
  2. [Order Service] -> 呼叫 Redis 執行 Lua 腳本
       │                  ├── 成功：可用庫存 -1，預留庫存 +1
       │                  └── 失敗：直接回傳庫存不足錯誤
       │
       ▼
  3. [Redis activeTag] -> 寫入 active:product:PROD-001 (5分鐘) 阻止對帳
       │
       ▼
  4. [MySQL t_outbox] -> 本地事務寫入發件箱，狀態標記為 PENDING
       │
       ▼
   [回傳成功給用戶：「下單成功！」] -> 階段 A 結束 (整體 API 耗時僅 2~5ms)

【階段 B：背景非同步落庫（可靠訊息傳遞，寫入 MySQL）】
  5. [Outbox Publisher] -> 背景分區批次掃描 t_outbox 中 PENDING 的資料 (批次撈取 500 條)
       │
       ▼
  6. [Kafka Broker] -> 郵差寄信，依 productID 作為 MessageKey 路由至 3 個分區
       │
       ▼
  7. [MySQL t_outbox] -> 寄信成功，將狀態批次更新為 PROCESSED
       │
       ▼
  8. [Kafka Consumer] -> 順序消費訊息，從 Headers 提取並還原 OpenTelemetry Trace
       │
       ▼
  9. [MySQL 事務落庫] -> 開啟 MySQL 本地事務執行落庫：
                           ├── 1. 修改 MySQL 可用與預留庫存 (ReserveStockSync)
                           └── 2. 建立 t_order 訂單資料
       │
       ▼
  10.[Commit Offset] -> 向 Kafka 回報消費完成，流程結束，資料達成最終一致
```

### 詳細資料流步驟說明
1. **用戶下單 (HTTP POST)**：用戶發送下單請求至 `/api/orders`。
2. **Gin Controller 解析**：Controller 層接收 JSON 請求，將其解析綁定至 Go 結構體變數（利用 `c.ShouldBindJSON` 的反射填充機制），同時在全域 Trace 樹上建立當前請求的 Span（獲取 Trace ID）。
3. **Redis Lua 預留可用庫存**：Service 層呼叫 Redis 預載入的 Lua 原子腳本，將 Redis 記憶體中商品的可用庫存減 1，預留庫存加 1。
   * *快取未命中處理*：若快取中無此商品，啟動 **DCL (雙重檢查鎖)**，搶鎖去 MySQL 查出庫存回寫 Redis 後重試。
4. **活躍標記設定**：於 Redis 寫入活躍標記 `active:product:{productId}` (5 分鐘 TTL)，重設過期計時器，以防背景定時對帳排程 (`ReconciliationJob`) 在下單落庫有時間差的情況下進行錯誤覆蓋。
5. **雙寫發件箱 (Outbox)**：將訂單事件與當前 Trace ID 序列化為 JSON，在同一個 MySQL 本地事務中寫入 `t_outbox` 表，標記狀態為 `PENDING`。利用資料庫 ACID 特性，若寫入失敗則回滾，並呼叫 Redis 把扣除的庫存加回去（補償釋放）。
6. **API 瞬間回傳**：回傳 `200 OK` 及訂單 ID。用戶看到「下單成功」。（此時 MySQL 還沒有正式建立這筆訂單，但 API 反應時間僅需 2~5ms）。
7. **背景 Outbox 掃描發送**：多個背景排程實例依據其 Instance Index 和 Count 執行餘數查詢，撈取 `PENDING` 的信件，批次發送至 Kafka 叢集，並調用 Bulk Update 更新狀態為 `PROCESSED`。
8. **Kafka 消費者消費並落庫**：背景 `OrderEventConsumer` 監聽 Kafka。讀取訊息後先經由 Redis 去重過濾器 (`SETNX`)。若是新訊息，從 Headers 提取 Trace ID 繼續追蹤鏈路，並在本地 GORM 事務中執行 MySQL 的 `ReserveStockSync` 扣減資料庫庫存，最後在 `t_order` 表建立訂單記錄，完成最終同步。如果是重複發送的訊息，直接 Commit 不執行落庫。

---

## 本地開發與快速啟動

### 1. 啟動基礎設施
確保本機已安裝 Docker Desktop 並啟動。在專案根目錄下啟動所有依賴容器：
```bash
docker compose up -d
```
將會啟動：MySQL (3307)、Redis (6379)、Zookeeper、Kafka (9092)、Kafka-UI (8080)、DTM (36789)、Jaeger (16686)。

### 2. 初始化與播種資料庫 (Seed)
執行以下指令會重置 MySQL 所有資料表，重建表格結構，並自動建立發件箱聯合索引 `idx_status_create`，最後載入初始商品庫存與使用者錢包資料：
```bash
go run cmd/db-seed/main.go
```

### 3. 啟動訂單服務 (HTTPServer & Workers)
```bash
go run cmd/order-service/main.go
```
啟動後服務將監聽在 `http://localhost:8081`，同時會在背景啟動 Asynq Worker、Outbox 發送排程器、Kafka 消費者與庫存對帳排程。

---

## 驗證與測試流程及案例

本專案的所有功能皆可在本地環境中手動或藉由指令進行測試驗證。以下為本系統的主要測試案例、詳細流程與預期結果：

### 案例一：傳統下單與非同步落庫（高併發主線）
* **測試目的**：驗證在高併發情境下，使用者下單能秒級回傳，且背景發件箱與 Kafka 能確保資料 At-Least-Once 安全落庫至 MySQL。
* **操作流程**：
  1. 發送下單請求：
     ```bash
     curl -X POST http://localhost:8081/api/orders \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-001", "quantity": 1, "price": 1000, "userId": "USER-001"}'
     ```
  2. 觀察終端機回應，預期將於 **2~5 毫秒內** 回傳訂單 ID 及資訊。
  3. 查詢該訂單落庫詳情（驗證非同步落庫是否已完成）：
     ```bash
     curl http://localhost:8081/api/orders/{orderId}
     ```
* **預期日誌與狀態**：
  * 控制台印出：`OutboxPublisher` 掃描到發件箱 PENDING 紀錄，將事件序列化投遞至 Kafka。
  * `OrderEventConsumer` 接收到 Kafka 訊息，開啟 MySQL 事務扣減商品可用庫存並建立訂單。
  * 查詢訂單時，能正確獲取狀態為 `PENDING_PAYMENT` 的訂單資料，代表落庫成功。

---

### 案例二：下單支付超時自癒（Asynq 延遲佇列）
* **測試目的**：驗證當用戶下單後 15 分鐘未付款時，系統是否能自動釋放鎖定的庫存並關閉訂單。
* **操作流程**：
  1. 使用專屬測試商品 `PROD-002`（系統會將此商品的超時延遲縮短至 **10 秒**，以利快速觀察結果）：
     ```bash
     curl -X POST http://localhost:8081/api/orders \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-002", "quantity": 1, "price": 1000, "userId": "USER-001"}'
     ```
  2. 下單後立刻查詢訂單狀態，預期為 `PENDING_PAYMENT`。
  3. 靜待 10 秒後，再次查詢訂單狀態：
     ```bash
     curl http://localhost:8081/api/orders/{orderId}
     ```
* **預期日誌與狀態**：
  * 10 秒後，控制台會看見 Asynq Worker 印出：`[Asynq] 收到訂單支付超時檢查任務`。
  * Worker 檢查該訂單仍未付款，啟動自癒補償：將 MySQL 中的訂單狀態修改為 `CANCELLED`，並將可用庫存加回、預留庫存扣除。
  * 再次查詢訂單時，訂單狀態已變更為 `CANCELLED`，且資料庫中的庫存已被安全歸還。

---

### 案例三：DTM Saga 分散式交易（一致性結帳與自動補償）
* **測試目的**：驗證當扣款成功時 Saga 順利提交；當錢包餘額不足導致扣款失敗時，DTM 協調器能自動反向呼叫補償介面，將先前預留的庫存釋放並取消訂單。
* **操作流程（正常提交）**：
  1. USER-001（餘額 1000 元）購買 10 元的商品：
     ```bash
     curl -X POST http://localhost:8081/api/orders/saga \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-001", "quantity": 1, "price": 10, "userId": "USER-001"}'
     ```
  2. 查詢該訂單狀態，預期為 `PAID`。
* **操作流程（餘額不足回滾）**：
  1. USER-001（餘額 1000 元）購買 1500 元商品（或使用餘額僅 10 元的 USER-002 購買 30 元商品）：
     ```bash
     curl -X POST http://localhost:8081/api/orders/saga \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-001", "quantity": 1, "price": 1500, "userId": "USER-001"}'
     ```
  2. 查詢該訂單狀態：
     ```bash
     curl http://localhost:8081/api/orders/{orderId}
     ```
* **預期日誌與狀態**：
  * **正常提交**：Saga 協調器依序呼叫「庫存預留 -> 訂單建立 -> 錢包扣款」皆成功。訂單狀態更新為 `PAID`，錢包餘額減少。Saga 交易成功後，背景非同步清除 Redis 快取以維持一致性。
  * **餘額不足回滾**：前兩步（預留庫存、建立訂單）成功，但第三步（錢包扣款）因餘額不足失敗。DTM 自動發起 Rollback，依序逆向呼叫「訂單取消（狀態更新為 `CANCELLED`）」與「庫存預留釋放（退回可用庫存）」。最終資料庫與快取的庫存重回交易前的數值，無髒資料殘留。

---

### 案例四：Kafka 消費失敗與死信佇列 (DLQ) 手動重處理
* **測試目的**：驗證當 MySQL 發生故障或 Consumer 處理異常時，系統能自動重試，重試 3 次失敗後歸檔至死信表並釋放佇列，修復後可一鍵重投遞。
* **操作流程**：
  1. 發送測試 API 開啟「模擬消費失敗」狀態開關：
     ```bash
     curl -X POST http://localhost:8081/api/test/toggle-dlq -H "Content-Type: application/json" -d '{"fail": true}'
     ```
  2. 發送針對 `PROD-DLQ-TEST` 的下單請求（此商品會觸發模擬失敗）：
     ```bash
     curl -X POST http://localhost:8081/api/orders \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-DLQ-TEST", "quantity": 1, "price": 1000, "userId": "USER-001"}'
     ```
  3. 觀察終端機日誌，Consumer 會執行 3 次指數退避重試，隨後將訊息寫入 `t_dlq_message` 死信表。
  4. 關閉模擬失敗開關：
     ```bash
     curl -X POST http://localhost:8081/api/test/toggle-dlq -H "Content-Type: application/json" -d '{"fail": false}'
     ```
  5. 發送重投遞請求（Reprocess）：
     ```bash
     curl -X POST http://localhost:8081/api/dlq/reprocess \
       -H "Content-Type: application/json" \
       -d '{"id": "{orderId}"}'
     ```
* **預期日誌與狀態**：
  * 開啟失敗時，消費者日誌印出 `failed to process order event asynchronously, retrying...` 3 次，隨後印出 `failed to process order event after max retries, sending to DLQ`，死信落庫 `t_dlq_message`。
  * 關閉失敗並發送 reprocess 後，DLQ 控制器從資料庫載入該死信並重新投遞至 Kafka。
  * 消費者重新順利消費，訂單成功建立，資料回復一致。

---

### 案例五：事件驅動編排式下單與支付分離（Flow 3）
* **測試目的**：驗證將「下單」與「支付」完全解耦之非同步編排式資料流。下單後訂單呈 `PENDING_PAYMENT` 狀態，付款後非同步扣減錢包餘額並透過 Kafka 事件非同步更新訂單狀態為 `PAID`、扣減預留庫存。
* **操作流程（正常結帳）**：
  1. 發送事件驅動下單請求：
     ```bash
     curl -X POST http://localhost:8081/api/orders/event-driven \
       -H "Content-Type: application/json" \
       -d '{"productId": "PROD-001", "quantity": 2, "price": 100, "userId": "USER-001"}'
     ```
  2. 觀察回應，獲取訂單 ID，且狀態為 `PENDING_PAYMENT`。
  3. 立刻查詢該商品之庫存（可用庫存應減少 2，預留庫存增加 2）：
     ```bash
     curl http://localhost:8081/api/products/PROD-001/stock
     ```
  4. 呼叫付款 API 執行付款：
     ```bash
     curl -X POST http://localhost:8081/api/payments/pay \
       -H "Content-Type: application/json" \
       -d '{"orderId": "{orderId}", "userId": "USER-001"}'
     ```
  5. 靜待 1 秒後，查詢訂單詳情：
     ```bash
     curl http://localhost:8081/api/orders/{orderId}
     ```
  6. 再次查詢該商品庫存（預留庫存應清零，可用庫存維持扣減後狀態）：
     ```bash
     curl http://localhost:8081/api/products/PROD-001/stock
     ```
* **預期日誌與狀態**：
  1. 下單後，`OrderEventConsumer` 消費 `order-events`，於 MySQL 建立訂單，商品 `stock` 扣減，`reserved_stock` 增加。
  2. 付款時，`PayOrderEventDriven` 扣除餘額，雙寫 `t_wallet_transaction` 與 `t_outbox`（Topic: `payment-events`）。
  3. `PaymentEventConsumer` 消費 `payment-events`，呼叫 `ProcessPaymentSuccess` 更新訂單為 `PAID`，將 DB 與 Redis 快取之預留庫存核銷，更新預留明細為 `COMPLETED`。

---

### 案例六：併發合併與順序路由壓測（壓力測試）
* **測試目的**：驗證 Singleflight 在快取擊穿時的併發合併效果，以及 Kafka Partition Key 能保證商品操作順序性且無資料庫行鎖競爭。
* **操作流程**：
  1. 確保服務正在運行。
  2. 執行我們提供的 Go 併發測試腳本：
     ```bash
     go run scratch/stress.go
     ```
* **預期日誌與狀態**：
  * **壓測一（查詢合併）**：併發發起 100 次相同商品的庫存查詢。預期控制台僅印出 1 次查詢 MySQL 的日誌，其餘 99 次請求皆共享該次查詢結果，證實 Singleflight 成功合併請求。
  * **壓測二（順序落庫）**：併發發起 50 次下單請求。預期 Kafka 消費端日誌顯示這 50 筆落庫交易全部路由至同一個 Kafka 分區並被順序消費，MySQL 未產生 any Deadlock 或行鎖競爭。

---

### 案例七：Outbox 掃描水平分區與管道化批次投遞驗證
* **測試目的**：驗證在多實例部署下，背景 Outbox 發送器能依據 CRC32 餘數自動並行發送，無鎖競爭且互不重複。
* **操作流程**：
  1. 執行專案提供的分區測試腳本：
     ```bash
     ./scratch/test_sharding.sh
     ```
* **預期結果**：
  * 腳本會重置資料庫，並同時啟動兩個 `order-service` 實例：
    - **實例 0** (Port: 8081, `instanceIndex: 0`, `instanceCount: 2`)
    - **實例 1** (Port: 8082, `instanceIndex: 1`, `instanceCount: 2`)
  * 併發發送 20 筆下單請求後，觀察各自的日誌：
    - 實例 0 日誌印出：`batch events successfully published to Kafka`，且 count 數量大約為 10。
    - 實例 1 日誌印出：`batch events successfully published to Kafka`，且 count 數量大約為 10。
    - 兩台機器同時撈取發送，總處理量為 20，無重疊或遺漏，證明無鎖分區發送邏輯完全正確。

---

## 可觀測性監控 Dashboard

* **Prometheus Metrics**：[http://localhost:9091](http://localhost:9091) (監控指標採集 Target 狀態)
* **Grafana Dashboard**：[http://localhost:3001](http://localhost:3001) (查看高併發 QPS、響應延遲與業務吞吐大面板，登入帳密 `admin / admin`)
* **Jaeger Tracing WebUI**：[http://localhost:16686](http://localhost:16686) (查看全鏈路分散式追蹤)
* **Kafka-UI**：[http://localhost:8080](http://localhost:8080) (監控 Kafka Topics、Brokers 與 Partitions)

---

## Kubernetes (K8s) 部署與分流驗證

本專案支援將微服務與所有基礎設施完整部署至 Kubernetes 叢集中。

### 1. 建置訂單服務映像檔
在專案根目錄下，使用 `Dockerfile` 編譯映像檔：
```bash
docker build -t order-service:latest .
```
> [!NOTE]
> 如果您是在 Minikube 環境中測試，請先切換 Docker 環境或直接將映像檔載入 Minikube 中：
> `minikube image load order-service:latest`

### 2. 部署微服務基礎設施
在 `deploy/k8s/` 目錄下部署 MySQL, Redis, Zookeeper, Kafka, DTM 與 Jaeger：
```bash
kubectl apply -f deploy/k8s/infrastructure.yaml
```

### 3. 部署訂單微服務 (StatefulSet)
一鍵啟動 ConfigMap、訂單服務與 NodePort 服務發現：
```bash
kubectl apply -f deploy/k8s/order-service.yaml
```

### 4. 驗證水平分流 (Sharding)
本系統的 StatefulSet 副本數預設設定為 2。
啟動後，請觀察 Pod 的日誌：
```bash
kubectl logs order-service-0 | grep StatefulSet
kubectl logs order-service-1 | grep StatefulSet
```
您將會看見 Pod-0 與 Pod-1 分別檢測到當前的 Hostname，並將 `InstanceIndex` 自動設為 `0` 與 `1`！這代表兩台機器將自動在 K8s 中並行且互斥地分區處理 MySQL 的 Outbox 資料，無需手動修改任何設定檔。



