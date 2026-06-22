package db

import (
	"fmt"
	"time"

	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// InitDB 初始化 MySQL GORM 資料庫連線池
func InitDB(cfg *config.MySQLConfiguration) (*gorm.DB, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		cfg.User,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		cfg.DBName,
	)

	// 使用驅動開啟 MySQL 連線
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to mysql: %w", err)
	}

	// 取得底層 SQL 資料庫物件以設定連線池參數
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("failed to get sql database instance: %w", err)
	}

	// 最佳化連線池設定
	sqlDB.SetMaxIdleConns(10)                  // 最大空閒連線數
	sqlDB.SetMaxOpenConns(100)                 // 最大開啟連線數
	sqlDB.SetConnMaxLifetime(time.Hour)        // 連線最大存活時間

	return db, nil
}
