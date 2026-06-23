package kafka

import (
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/config"
	"go.uber.org/zap"
)

// InitKafkaTopic 檢查並確保 Kafka 中的 Topic 已被創建，若無則動態創建它
func InitKafkaTopic(cfg *config.KafkaConfiguration) error {
	if len(cfg.Brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}

	// 連線至任意一個 broker
	addr := cfg.Brokers[0]
	conn, err := kafka.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to dial kafka: %w", err)
	}
	defer conn.Close()

	// 取得當前的 controller 節點
	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to get controller: %w", err)
	}

	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	controllerConn, err := kafka.Dial("tcp", controllerAddr)
	if err != nil {
		return fmt.Errorf("failed to dial controller conn: %w", err)
	}
	defer controllerConn.Close()

	// 檢查 topic 是否已存在
	partitions, err := conn.ReadPartitions()
	topicExists := false
	if err == nil {
		for _, p := range partitions {
			if p.Topic == cfg.Topic {
				topicExists = true
				break
			}
		}
	}

	if topicExists {
		zap.L().Info("Kafka topic already exists", zap.String("topic", cfg.Topic))
		return nil
	}

	// 建立 topic 配置，此處為了簡單起見預設設定為 1 partition 和 1 replication factor
	topicConfigs := []kafka.TopicConfig{
		{
			Topic:             cfg.Topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		},
	}

	err = controllerConn.CreateTopics(topicConfigs...)
	if err != nil {
		return fmt.Errorf("failed to create topic %s: %w", cfg.Topic, err)
	}

	zap.L().Info("successfully created Kafka topic", zap.String("topic", cfg.Topic))
	return nil
}

// NewKafkaWriter 宣告一個 Kafka Writer 實體 (生產者)
func NewKafkaWriter(cfg *config.KafkaConfiguration) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
		RequiredAcks: kafka.RequireAll, // 強等冪/落盤保證
	}
}

// NewKafkaReader 宣告一個 Kafka Reader 實體 (消費者)
func NewKafkaReader(cfg *config.KafkaConfiguration) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		Topic:          cfg.Topic,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: 1 * time.Second,
		StartOffset:    kafka.FirstOffset, // 從最早的地方開始讀取
	})
}
