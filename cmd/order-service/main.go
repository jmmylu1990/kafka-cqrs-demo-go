package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/hibiken/asynq"
	commonAsynq "github.com/vanliou/kafka-cqrs-demo-go/internal/common/asynq"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
	commonDb "github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	commonKafka "github.com/vanliou/kafka-cqrs-demo-go/internal/common/kafka"
	commonLog "github.com/vanliou/kafka-cqrs-demo-go/internal/common/log"
	commonRedis "github.com/vanliou/kafka-cqrs-demo-go/internal/common/redis"
	commonTelemetry "github.com/vanliou/kafka-cqrs-demo-go/internal/common/telemetry"
	orderController "github.com/vanliou/kafka-cqrs-demo-go/internal/order/controller"
	orderData "github.com/vanliou/kafka-cqrs-demo-go/internal/order/data"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/scheduler"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/order/server"
	orderService "github.com/vanliou/kafka-cqrs-demo-go/internal/order/service"
	orderTasks "github.com/vanliou/kafka-cqrs-demo-go/internal/order/tasks"
	paymentTasks "github.com/vanliou/kafka-cqrs-demo-go/internal/payment/tasks"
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

	// 1.1 若 InstanceIndex 為 -1 且處於 K8s StatefulSet 環境中，自動從 Hostname 解析 Pod 序號
	if cfg.Scheduler.InstanceIndex == -1 {
		if hostname, err := os.Hostname(); err == nil {
			lastDash := strings.LastIndex(hostname, "-")
			if lastDash != -1 && lastDash < len(hostname)-1 {
				var index int
				if n, fmtErr := fmt.Sscanf(hostname[lastDash+1:], "%d", &index); fmtErr == nil && n == 1 {
					cfg.Scheduler.InstanceIndex = index
					log.Printf("[StatefulSet] 偵測到運行於 K8s 叢集環境中，依據主機名 %s 自動將 InstanceIndex 設定為 %d\n", hostname, index)
				} else {
					cfg.Scheduler.InstanceIndex = 0
				}
			} else {
				cfg.Scheduler.InstanceIndex = 0
			}
		} else {
			cfg.Scheduler.InstanceIndex = 0
		}
	}

	// 2. 初始化日誌模組
	logger, err := commonLog.InitLogger(cfg.Log.Level, cfg.Log.Filename)
	if err != nil {
		log.Fatalf("failed to initialize logger: %v", err)
	}
	defer logger.Sync()

	zap.L().Info("logger successfully initialized", zap.String("service", cfg.Server.Name))

	// 2.1 初始化 OpenTelemetry 全鏈路追蹤
	_, traceCleanup, err := commonTelemetry.InitTracerProvider(cfg.Server.Name, cfg.Telemetry.JaegerEndpoint)
	if err != nil {
		zap.L().Fatal("failed to initialize tracer provider", zap.Error(err))
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := traceCleanup(cleanupCtx); err != nil {
			zap.L().Error("failed to shutdown tracer provider", zap.Error(err))
		}
	}()

	// 3. 連線 MySQL GORM
	database, err := commonDb.InitDB(&cfg.MySQL)
	if err != nil {
		zap.L().Fatal("failed to initialize mysql connection", zap.Error(err))
	}
	zap.L().Info("mysql database connection successfully established!")

	// 4. 連線 Redis 客戶端
	redisClient, err := commonRedis.InitRedisClient(&cfg.Redis)
	if err != nil {
		zap.L().Fatal("failed to initialize redis client", zap.Error(err))
	}
	defer redisClient.Close()
	zap.L().Info("redis client connection successfully established!")

	// 4.1 預載入 Redis Lua 腳本以減少大併發下的網路開銷
	luaCtx := context.Background()
	if err := orderData.ReserveScript.Load(luaCtx, redisClient).Err(); err != nil {
		zap.L().Fatal("failed to preload Redis ReserveScript", zap.Error(err))
	}
	if err := orderData.CommitScript.Load(luaCtx, redisClient).Err(); err != nil {
		zap.L().Fatal("failed to preload Redis CommitScript", zap.Error(err))
	}
	if err := orderData.ReleaseScript.Load(luaCtx, redisClient).Err(); err != nil {
		zap.L().Fatal("failed to preload Redis ReleaseScript", zap.Error(err))
	}
	if err := orderData.RefundScript.Load(luaCtx, redisClient).Err(); err != nil {
		zap.L().Fatal("failed to preload Redis RefundScript", zap.Error(err))
	}
	zap.L().Info("all Redis Lua scripts preloaded successfully!")

	// 5. 初始化 Redsync 分散式鎖管理器
	rs := commonRedis.InitRedsync(redisClient)

	// 5.1 初始化 Kafka Topic、Writer 與 Reader
	if err := commonKafka.InitKafkaTopic(&cfg.Kafka); err != nil {
		zap.L().Fatal("failed to initialize kafka topic", zap.Error(err))
	}
	kafkaWriter := commonKafka.NewKafkaWriter(&cfg.Kafka)
	defer kafkaWriter.Close()
	zap.L().Info("kafka writer successfully initialized!")

	kafkaReader := commonKafka.NewKafkaReader(&cfg.Kafka)
	defer kafkaReader.Close()
	zap.L().Info("kafka reader successfully initialized!")

	paymentKafkaReader := commonKafka.NewKafkaReaderForTopic(&cfg.Kafka, "payment-events")
	defer paymentKafkaReader.Close()
	zap.L().Info("payment events kafka reader successfully initialized!")

	// 5.2 初始化 Asynq Client
	asynqOpt := commonAsynq.NewRedisClientOpt(&cfg.Redis)
	asynqClient := asynq.NewClient(asynqOpt)
	defer asynqClient.Close()
	zap.L().Info("asynq client successfully initialized!")

	// 6. 手動相依性注入 (DIP - 依賴反轉原則)
	orderRepo := orderData.NewOrderRepo(database)
	productRepo := orderData.NewProductRepo(database)
	outboxRepo := orderData.NewOutboxRepo(database)
	orderSvc := orderService.NewOrderService(orderRepo, productRepo, outboxRepo, redisClient, rs, database)
	orderCtrl := orderController.NewOrderController(orderSvc, asynqClient)
	sagaCtrl := orderController.NewSagaController(database, cfg.Dtm.Server, asynqClient, redisClient, rs, productRepo)
	dlqCtrl := orderController.NewDlqController(database, kafkaWriter)

	// 6.0.1 初始化 Asynq Server (Worker) 與註冊任務處理器
	asynqServer := asynq.NewServer(asynqOpt, asynq.Config{
		Concurrency: 2, // 兩個並發處理線程
	})
	defer asynqServer.Shutdown()

	deadlineHandler := orderTasks.NewPaymentDeadlineHandler(database, productRepo, orderSvc, cfg.Dtm.Server)

	asynqMux := asynq.NewServeMux()
	asynqMux.HandleFunc(paymentTasks.TypeRefundPayment, paymentTasks.HandleRefundPaymentTask)
	asynqMux.Handle(orderTasks.TypePaymentDeadline, deadlineHandler)

	// 啟動 Asynq 背景消費 Server (Worker)
	go func() {
		if err := asynqServer.Run(asynqMux); err != nil {
			zap.L().Fatal("asynq server worker stopped with error", zap.Error(err))
		}
	}()
	zap.L().Info("asynq server worker successfully started!")

	// 6.1 啟動時執行熱點商品預熱
	if err := orderSvc.PrewarmHotProducts(context.Background()); err != nil {
		zap.L().Error("failed to prewarm hot products stock", zap.Error(err))
	} else {
		zap.L().Info("successfully prewarmed hot products stock in Redis!")
	}

	// 6.2 啟動背景可靠發件箱 Outbox Publisher
	outboxPublisher := scheduler.NewOutboxPublisher(
		outboxRepo,
		kafkaWriter,
		500*time.Millisecond,
		cfg.Scheduler.InstanceIndex,
		cfg.Scheduler.InstanceCount,
		cfg.Scheduler.BatchSize,
	)
	publisherCtx, cancelPublisher := context.WithCancel(context.Background())
	defer cancelPublisher()
	go outboxPublisher.Start(publisherCtx)

	// 6.3 啟動背景 Kafka 異步落庫消費者 (CQRS 讀端)
	eventConsumer := server.NewOrderEventConsumer(kafkaReader, orderRepo, productRepo, database, redisClient)
	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	defer cancelConsumer()
	go eventConsumer.Start(consumerCtx)

	// 6.3.1 啟動背景 Kafka 支付成功消費者 (Choreography Flow 3)
	paymentConsumer := server.NewPaymentEventConsumer(paymentKafkaReader, orderSvc, database)
	payConsumerCtx, cancelPayConsumer := context.WithCancel(context.Background())
	defer cancelPayConsumer()
	go paymentConsumer.Start(payConsumerCtx)

	// 6.4 啟動背景庫存對帳與快取自癒排程 (每 10 秒對帳一次，以利展示效果)
	reconciliationJob := scheduler.NewReconciliationJob(productRepo, redisClient, 10*time.Second)
	reconCtx, cancelRecon := context.WithCancel(context.Background())
	defer cancelRecon()
	go reconciliationJob.Start(reconCtx)

	// 7. 啟動 HTTP 伺服器
	router := server.InitHTTPServer(orderCtrl, sagaCtrl, dlqCtrl)
	addr := fmt.Sprintf(":%d", cfg.Server.Port)
	zap.L().Info("starting http server...", zap.String("address", addr))
	if err := router.Run(addr); err != nil {
		zap.L().Fatal("failed to run gin http server", zap.Error(err))
	}
}
