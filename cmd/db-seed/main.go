package main

import (
	"flag"
	"log"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
	commonDb "github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	commonLog "github.com/vanliou/kafka-cqrs-demo-go/internal/common/log"
	"go.uber.org/zap"
)

func main() {
	configPath := flag.String("config", "configs/order.yaml", "組態設定檔路徑")
	flag.Parse()

	// 1. 載入組態設定
	cfg, err := config.LoadConfiguration(*configPath)
	if err != nil {
		log.Fatalf("failed to load configuration: %v", err)
	}

	// 2. 初始化日誌模組
	logger, err := commonLog.InitLogger(cfg.Log.Level, cfg.Log.Filename)
	if err != nil {
		log.Fatalf("failed to initialize logger: %v", err)
	}
	defer logger.Sync()

	zap.L().Info("db-seed: 正在初始化資料庫連線...")

	// 3. 連線資料庫
	database, err := commonDb.InitDB(&cfg.MySQL)
	if err != nil {
		zap.L().Fatal("failed to initialize database connection", zap.Error(err))
	}

	zap.L().Info("db-seed: 資料庫連線成功，正在進行資料表結構自動遷移 (AutoMigrate)...")

	// 4. 重置/刪除舊資料表 (以確保每次 seed 都是全新乾淨的環境)
	models := []interface{}{
		&commonDb.Order{},
		&commonDb.Inventory{},
		&commonDb.StockReservation{},
		&commonDb.Wallet{},
		&commonDb.WalletTransaction{},
		&commonDb.DlqMessage{},
		&commonDb.PaymentRefundRetryTask{},
		&commonDb.Outbox{},
	}

	// 為了方便測試，手動刪除資料表重置資料
	for _, model := range models {
		if err := database.Migrator().DropTable(model); err != nil {
			zap.L().Warn("db-seed: 刪除資料表失敗", zap.Error(err))
		}
	}

	// 5. 執行自動遷移
	err = database.AutoMigrate(models...)
	if err != nil {
		zap.L().Fatal("failed to perform database schema migration", zap.Error(err))
	}
	zap.L().Info("db-seed: 資料表結構遷移成功！開始寫入種子資料...")

	// 6. 批次寫入種子資料 - 商品庫存 (GORM Batch Insert)
	inventories := []commonDb.Inventory{
		{ProductID: "PROD-001", Stock: 100, ReservedStock: 0, IsHot: true, Version: 1},
		{ProductID: "PROD-002", Stock: 5, ReservedStock: 0, IsHot: false, Version: 1},
		{ProductID: "PROD-003", Stock: 0, ReservedStock: 0, IsHot: false, Version: 1},
		{ProductID: "PROD-DLQ-TEST", Stock: 100, ReservedStock: 0, IsHot: true, Version: 1},
	}

	// 直接傳入切片指標進行單次 SQL 批次寫入
	if err := database.Create(&inventories).Error; err != nil {
		zap.L().Fatal("db-seed: 建立商品庫存種子資料失敗", zap.Error(err))
	}

	// 7. 批次寫入種子資料 - 使用者錢包 (GORM Batch Insert)
	wallets := []commonDb.Wallet{
		{UserID: "USER-001", Balance: 100000}, // 1000 元 (單位: 分)
		{UserID: "USER-002", Balance: 1000},   // 10 元 (單位: 分)
	}

	// 直接傳入切片指標進行單次 SQL 批次寫入
	if err := database.Create(&wallets).Error; err != nil {
		zap.L().Fatal("db-seed: 建立使用者錢包種子資料失敗", zap.Error(err))
	}

	zap.L().Info("db-seed: 所有種子資料批次寫入成功，資料庫重置完成！")
}
