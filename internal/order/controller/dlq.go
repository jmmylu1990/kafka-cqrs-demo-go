package controller

import (
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
	"github.com/vanliou/kafka-cqrs-demo-go/internal/common/db"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type DlqController struct {
	db          *gorm.DB
	kafkaWriter *kafka.Writer
}

// MockDLQFail 模擬 DLQ 失敗的開關 (全域變數，供 consumer.go 讀取)
var MockDLQFail = false

// NewDlqController 建立死信佇列控制器
func NewDlqController(database *gorm.DB, kafkaWriter *kafka.Writer) *DlqController {
	return &DlqController{
		db:          database,
		kafkaWriter: kafkaWriter,
	}
}

type ReprocessRequest struct {
	ID string `json:"id" binding:"required"`
}

// ToggleMockDlqFail 切換模擬 DLQ 失敗狀態
func (ctrl *DlqController) ToggleMockDlqFail(c *gin.Context) {
	var req struct {
		Fail bool `json:"fail"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	MockDLQFail = req.Fail
	zap.L().Info("[DLQ] 模擬 DLQ 失敗狀態已更新", zap.Bool("fail", MockDLQFail))
	c.JSON(http.StatusOK, gin.H{
		"message": fmt.Sprintf("MockDLQFail toggled to %v", req.Fail),
	})
}

// ReprocessDlqMessage 一鍵重處理死信訊息
func (ctrl *DlqController) ReprocessDlqMessage(c *gin.Context) {
	var req ReprocessRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	zap.L().Info("[DLQ] 收到死信重處理請求", zap.String("id", req.ID))

	// 1. 查詢死信記錄
	var dlqMsg db.DlqMessage
	if err := ctrl.db.Where("id = ? AND status = ?", req.ID, "PENDING").First(&dlqMsg).Error; err != nil {
		if gorm.ErrRecordNotFound == err {
			c.JSON(http.StatusNotFound, gin.H{"error": "PENDING DLQ message not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// 2. 重新投遞到 Kafka (利用 ID 作為 message key 保證順序性)
	msg := kafka.Message{
		Topic: dlqMsg.Topic,
		Key:   []byte(dlqMsg.ID),
		Value: []byte(dlqMsg.MessageContent),
		Time:  time.Now(),
	}

	if err := ctrl.kafkaWriter.WriteMessages(c.Request.Context(), msg); err != nil {
		zap.L().Error("[DLQ] 重新投遞 Kafka 失敗", zap.String("id", req.ID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("failed to publish to Kafka: %v", err)})
		return
	}

	// 3. 更新死信記錄狀態為 REPROCESSED
	if err := ctrl.db.Model(&dlqMsg).Update("status", "REPROCESSED").Error; err != nil {
		zap.L().Error("[DLQ] 更新死信狀態失敗", zap.String("id", req.ID), zap.Error(err))
		c.JSON(http.StatusOK, gin.H{
			"message": "message republished but failed to update status in DB",
			"id":      req.ID,
		})
		return
	}

	zap.L().Info("[DLQ] 死信重處理成功", zap.String("id", req.ID))
	c.JSON(http.StatusOK, gin.H{
		"message": "DLQ message successfully reprocessed and republished!",
		"id":      req.ID,
	})
}
