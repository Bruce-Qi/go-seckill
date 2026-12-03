package cache

import "fmt"

// 同一活动的所有 key 用 {sk:act:<id>} 作为 hash tag，
// 保证在 Redis Cluster 下落在同一个 slot，Lua 才能多 key 原子操作。
func tag(activityID int64) string { return fmt.Sprintf("{sk:act:%d}", activityID) }

func StockKey(activityID int64) string   { return tag(activityID) + ":stock" }   // hash: total/sold
func UserKey(activityID int64) string    { return tag(activityID) + ":user" }    // hash: userID -> 已买数
func PendingKey(activityID int64) string { return tag(activityID) + ":pending" } // zset: orderNo -> 占位时间(本地消息表)
func PayloadKey(activityID int64) string { return tag(activityID) + ":payload" } // hash: orderNo -> 消息体
func DelayKey(activityID int64) string   { return tag(activityID) + ":delay" }   // zset: orderNo -> 应取消时间

func IdemKey(activityID int64, requestID string) string {
	return fmt.Sprintf("%s:idem:%s", tag(activityID), requestID)
}

func RevertGuardKey(activityID int64, orderNo string) string {
	return fmt.Sprintf("%s:revert:%s", tag(activityID), orderNo)
}

func UserRateKey(userID int64) string { return fmt.Sprintf("sk:rate:u:%d", userID) }

const OrderStream = "sk:stream:order"
const OrderGroup = "sk:group:order"

// OrderDeadLetterStream 存放重试耗尽或解不出来的消息。
// 不设过期：它是需要人来看的证据，自动清掉等于把问题藏起来。
const OrderDeadLetterStream = "sk:stream:order:dlq"
