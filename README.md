# High-Concurrency Event-Driven CQRS Order System (Go Version)

本專案是從原有的 Java `kafka-cqrs-demo` 專案重構而來的 Go 語言版本。

專案旨在實現高併發、事件驅動的 CQRS 架構與 Saga 分散式事務控制。為了向面試官展示漸進式重構的過程，本專案將採用演進式開發，逐步引入 ORM、快取防護、Kafka 非同步同步及 DTM Saga。

目前專案處於**初始化階段**。

---

## 當前技術棧

* **語言與運行環境**：Go (1.25+)
* **組態設定管理**：Viper
* **結構化日誌**：Zap Logger

---

## 專案目錄結構 (當前)

```text
.
├── cmd
│   └── order-service   # 訂單服務主入口
├── configs             # 組態設定目錄 (YAML)
├── go.mod
├── go.sum
└── internal
    └── common          # 通用模組
        ├── config      # Viper 參數載入器
        └── log         # Zap 全域日誌配置
```

---

## 本地開發與快速啟動

### 啟動服務
您可以使用以下命令直接啟動服務，驗證組態設定載入與日誌模組：
```bash
go run cmd/order-service/main.go
```
啟動後，控制台應輸出載入成功的 Zap 結構化日誌，並在本地生成日誌檔案。
