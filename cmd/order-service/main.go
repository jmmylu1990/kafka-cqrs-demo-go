package main

import (
	"flag"
	"log"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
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

	zap.L().Info("logger successfully initialized", zap.String("service", cfg.Server.Name))
	zap.L().Info("Commit 1 completed successfully!")
}
