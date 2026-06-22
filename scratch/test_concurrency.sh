#!/bin/bash
# 同步發起 5 個併發請求查詢 PROD-001 庫存
echo "正在發起 5 個併發請求..."
for i in {1..5}; do
  curl -s http://localhost:8081/api/products/PROD-001/stock > /dev/null &
done

# 等待所有背景任務完成
wait
echo "所有併發請求執行完畢！"
