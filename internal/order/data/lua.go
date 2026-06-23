package data

import "github.com/redis/go-redis/v9"

// Lua 腳本：原子庫存預留與釋放等操作
// 支援 Redis Cluster 叢集，所有相關的鍵都必須使用 {product:productId} 的 Hash Tag
var (
	// ReserveScript 原子預扣可用庫存，並增加預留庫存
	// KEYS[1]: 可用庫存 key (e.g. {product:productId}:stock)
	// KEYS[2]: 預留庫存 key (e.g. {product:productId}:reserved)
	// ARGV[1]: 扣減庫存數量 (quantity)
	// 返回值：
	//  1: 預留成功
	//  0: 可用庫存不足
	// -1: 快取未命中 (keys 不存在)
	ReserveScript = redis.NewScript(`
		local stockKey = KEYS[1]
		local reservedKey = KEYS[2]
		local quantity = tonumber(ARGV[1])

		local stockExists = redis.call('EXISTS', stockKey)
		if stockExists == 0 then
			return -1
		end

		local stock = tonumber(redis.call('GET', stockKey) or "0")
		if stock < quantity then
			return 0
		end

		redis.call('DECRBY', stockKey, quantity)
		redis.call('INCRBY', reservedKey, quantity)
		return 1
	`)

	// CommitScript 確認預留庫存扣減，完成庫存交易
	// KEYS[1]: 預留庫存 key (e.g. {product:productId}:reserved)
	// ARGV[1]: 扣減庫存數量 (quantity)
	// 返回值：
	//  1: 提交成功
	//  0: 預留庫存不足
	// -1: 快取未命中 (key 不存在)
	CommitScript = redis.NewScript(`
		local reservedKey = KEYS[1]
		local quantity = tonumber(ARGV[1])

		local reservedExists = redis.call('EXISTS', reservedKey)
		if reservedExists == 0 then
			return -1
		end

		local reserved = tonumber(redis.call('GET', reservedKey) or "0")
		if reserved < quantity then
			return 0
		end

		redis.call('DECRBY', reservedKey, quantity)
		return 1
	`)

	// ReleaseScript 釋放預留庫存，將其退回可用庫存 (補償/取消訂單用)
	// KEYS[1]: 可用庫存 key (e.g. {product:productId}:stock)
	// KEYS[2]: 預留庫存 key (e.g. {product:productId}:reserved)
	// ARGV[1]: 釋放數量 (quantity)
	// 返回值：
	//  1: 釋放成功
	//  0: 預留庫存不足以釋放
	// -1: 快取未命中 (keys 不存在)
	ReleaseScript = redis.NewScript(`
		local stockKey = KEYS[1]
		local reservedKey = KEYS[2]
		local quantity = tonumber(ARGV[1])

		local stockExists = redis.call('EXISTS', stockKey)
		local reservedExists = redis.call('EXISTS', reservedKey)

		if stockExists == 0 or reservedExists == 0 then
			return -1
		end

		local reserved = tonumber(redis.call('GET', reservedKey) or "0")
		if reserved < quantity then
			return 0
		end

		redis.call('INCRBY', stockKey, quantity)
		redis.call('DECRBY', reservedKey, quantity)
		return 1
	`)

	// RefundScript 售後退款直接將數量加回可用庫存
	// KEYS[1]: 可用庫存 key (e.g. {product:productId}:stock)
	// ARGV[1]: 退款數量 (quantity)
	// 返回值：
	//  1: 退款成功
	// -1: 快取未命中 (key 不存在)
	RefundScript = redis.NewScript(`
		local stockKey = KEYS[1]
		local quantity = tonumber(ARGV[1])

		local stockExists = redis.call('EXISTS', stockKey)
		if stockExists == 0 then
			return -1
		end

		redis.call('INCRBY', stockKey, quantity)
		return 1
	`)
)
