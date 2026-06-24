package asynq

import (
	"fmt"

	"github.com/hibiken/asynq"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
)

// NewRedisClientOpt 建立 Asynq 使用的 Redis 連線設定
func NewRedisClientOpt(cfg *config.RedisConfiguration) asynq.RedisClientOpt {
	return asynq.RedisClientOpt{
		Addr:     fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Password: cfg.Password,
		DB:       cfg.DB,
	}
}
