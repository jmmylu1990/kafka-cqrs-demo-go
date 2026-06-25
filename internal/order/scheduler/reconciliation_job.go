package scheduler

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/biz"
	"go.uber.org/zap"
)

type ReconciliationJob struct {
	productRepo biz.ProductRepo
	redisClient *redis.Client
	interval    time.Duration
}

// NewReconciliationJob 建立庫存對帳與快取自癒排程器
func NewReconciliationJob(productRepo biz.ProductRepo, redisClient *redis.Client, interval time.Duration) *ReconciliationJob {
	return &ReconciliationJob{
		productRepo: productRepo,
		redisClient: redisClient,
		interval:    interval,
	}
}

// Start 啟動背景對帳與自癒排程
func (j *ReconciliationJob) Start(ctx context.Context) {
	zap.L().Info("ReconciliationJob background worker successfully started...")
	ticker := time.NewTicker(j.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			zap.L().Info("ReconciliationJob stopping due to context cancellation...")
			return
		case <-ticker.C:
			j.reconcile(ctx)
		}
	}
}

func (j *ReconciliationJob) reconcile(ctx context.Context) {
	zap.L().Info("[Reconciliation] 開始執行庫存對帳與快取自癒排程...")

	// 1. 從 MySQL 撈取所有商品庫存資訊
	products, err := j.productRepo.ListAll(ctx)
	if err != nil {
		zap.L().Error("[Reconciliation] failed to list all products from MySQL", zap.Error(err))
		return
	}

	for _, p := range products {
		productID := p.ProductID

		// 2. 檢查 Redis 中是否有活躍標記 "active:product:{productId}"
		activeKey := "active:product:" + productID
		exists, err := j.redisClient.Exists(ctx, activeKey).Result()
		if err != nil {
			zap.L().Error("[Reconciliation] failed to check active tag in Redis", zap.String("productId", productID), zap.Error(err))
			continue
		}

		if exists > 0 {
			zap.L().Info("[Reconciliation] 商品處於活躍狀態，跳過本次對帳", zap.String("productId", productID))
			continue
		}

		// 3. 檢查 Redis 快取中的 stock 與 reserved_stock
		stockKey := "{product:" + productID + "}:stock"
		reservedKey := "{product:" + productID + "}:reserved"

		redisStockVal, errStock := j.redisClient.Get(ctx, stockKey).Result()
		redisReservedVal, errReserved := j.redisClient.Get(ctx, reservedKey).Result()

		// 如果 Redis Key 不存在，或者值不一致，則進行覆蓋自癒
		needRepair := false
		mismatchReason := ""

		if errStock == redis.Nil || errReserved == redis.Nil {
			needRepair = true
			mismatchReason = "cache missed"
		} else if errStock != nil || errReserved != nil {
			zap.L().Error("[Reconciliation] failed to get Redis stock keys", zap.String("productId", productID), zap.Error(errStock), zap.Error(errReserved))
			continue
		} else {
			redisStock, _ := strconv.Atoi(redisStockVal)
			redisReserved, _ := strconv.Atoi(redisReservedVal)

			if redisStock != p.Stock || redisReserved != p.ReservedStock {
				needRepair = true
				mismatchReason = fmt.Sprintf("value mismatch (Redis stock: %d, DB stock: %d; Redis reserved: %d, DB reserved: %d)",
					redisStock, p.Stock, redisReserved, p.ReservedStock)
			}
		}

		if needRepair {
			zap.L().Warn("[Reconciliation] 檢測到庫存快取不一致，啟動自癒修正",
				zap.String("productId", productID),
				zap.String("reason", mismatchReason),
			)

			// 依據冷熱商品類型給予對應 TTL
			var ttl time.Duration
			if p.IsHot {
				jitter := time.Duration(rand.Intn(7200)) * time.Second
				ttl = time.Hour*24 + jitter
			} else {
				ttl = time.Second * 60
			}

			// 修正 Redis 中的快取庫存值
			if err := j.redisClient.Set(ctx, stockKey, p.Stock, ttl).Err(); err != nil {
				zap.L().Error("[Reconciliation] failed to repair stock cache", zap.String("productId", productID), zap.Error(err))
				continue
			}
			if err := j.redisClient.Set(ctx, reservedKey, p.ReservedStock, ttl).Err(); err != nil {
				zap.L().Error("[Reconciliation] failed to repair reserved stock cache", zap.String("productId", productID), zap.Error(err))
				continue
			}

			zap.L().Info("[Reconciliation] 庫存快取自癒修復完成",
				zap.String("productId", productID),
				zap.Int("stock", p.Stock),
				zap.Int("reserved", p.ReservedStock),
				zap.Duration("ttl", ttl),
			)
		}
	}

	zap.L().Info("[Reconciliation] 庫存對帳與自癒排程執行完畢。")
}
