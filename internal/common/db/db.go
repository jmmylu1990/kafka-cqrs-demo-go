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
	maxOpen := cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 100
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 10
	}
	lifetime := time.Hour
	if cfg.ConnMaxLifetime != "" {
		if parsedLifetime, err := time.ParseDuration(cfg.ConnMaxLifetime); err == nil {
			lifetime = parsedLifetime
		}
	}

	sqlDB.SetMaxIdleConns(maxIdle)
	sqlDB.SetMaxOpenConns(maxOpen)
	sqlDB.SetConnMaxLifetime(lifetime)

	// 確保 DTM 子事務屏障 (Barrier) 資料庫與資料表存在
	if err := db.Exec("CREATE DATABASE IF NOT EXISTS dtm_barrier").Error; err != nil {
		return nil, fmt.Errorf("failed to create dtm_barrier database: %w", err)
	}

	barrierSQL := `
	CREATE TABLE IF NOT EXISTS dtm_barrier.barrier (
		id bigint(22) NOT NULL AUTO_INCREMENT,
		trans_type varchar(45) DEFAULT '',
		gid varchar(128) DEFAULT '',
		branch_id varchar(128) DEFAULT '',
		op varchar(45) DEFAULT '',
		barrier_id varchar(45) DEFAULT '',
		reason varchar(45) DEFAULT '' COMMENT 'the branch type who insert this record',
		create_time datetime DEFAULT CURRENT_TIMESTAMP,
		update_time datetime DEFAULT CURRENT_TIMESTAMP,
		PRIMARY KEY (id),
		UNIQUE KEY uniq_barrier (gid, branch_id, op, barrier_id),
		KEY idx_create_time (create_time),
		KEY idx_update_time (update_time)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`

	if err := db.Exec(barrierSQL).Error; err != nil {
		return nil, fmt.Errorf("failed to create dtm_barrier.barrier table: %w", err)
	}

	return db, nil
}
