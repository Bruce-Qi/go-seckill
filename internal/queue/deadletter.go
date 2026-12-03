package queue

import (
	"context"
	"encoding/json"

	"github.com/bruce/go-seckill/internal/model"
)

// 死信查询：只读。
//
// 为什么不提供"重放死信"：一条消息进死信，意味着它已经被对账任务盯上了 ——
// 超过 SK_PENDING_DEADLINE_SEC 之后 drainPending 会回补库存、作废这笔订单。
// 这时候把死信重新投回落库队列，就是拿着一份"库存已经还回去了"的消息去建订单，
// 等于凭空多卖一件。重放必须重新走一次下单链路（重新扣库存），
// 而不是把旧消息塞回队列中段 —— 所以这里只给"看"，不给"重投"。
//
// 真要补单，运维拿到 order_no 和 body 之后走补偿流程（人工确认 + 重新下单），
// 这个决定不该由一个 HTTP 接口替人做。

// DeadLetterItem 死信里的一条记录。字段名对齐两种后端：
// Redis 存在 stream 的 field 里，Kafka 存在 record header 里。
type DeadLetterItem struct {
	// ID 这条记录在死信里的位置。Redis 是 stream entry id，Kafka 是 topic/partition/offset。
	ID string `json:"id"`
	// Reason retry_exhausted（投满次数仍落不了库）| decode_failed（消息解不出来）
	Reason   string `json:"reason"`
	Attempts int    `json:"attempts"`
	// Origin 原消息在源队列里的位置，用来回查原始队列的现场。
	Origin   string `json:"origin"`
	ParkedAt string `json:"parked_at"`
	// OrderNo 从 body 里解出来的订单号；decode_failed 的记录解不出来，为空。
	OrderNo string `json:"order_no,omitempty"`
	// Body 原始消息体，原样返回。排查和补单都要靠它，不做任何裁剪。
	Body string `json:"body,omitempty"`
}

// DeadLetterPage 一次查询的结果。
type DeadLetterPage struct {
	Backend string `json:"backend"` // redis | kafka
	Name    string `json:"name"`    // 死信 stream / topic 名字
	// Total 死信里总共有多少条。
	//   Redis：XLEN，精确 —— 死信 stream 不设过期、不做 trim，是给人看的证据。
	//   Kafka：各分区 (高水位 - 低水位) 之和，会被 retention 削掉，所以是"现在还留着多少"，
	//          不是"历史上一共进过多少"。
	Total int64            `json:"total"`
	Items []DeadLetterItem `json:"items"` // 最新的在前
}

// DeadLetterReader 两种后端都实现它。查死信是运维动作，和收发消息无关，
// 所以单独一个接口 —— 不塞进 Producer / Consumer，免得每个实现都被迫长出这段。
type DeadLetterReader interface {
	// DeadLetters 返回最近的 limit 条死信，最新的在前。
	DeadLetters(ctx context.Context, limit int64) (DeadLetterPage, error)
}

// deadLetterLimit 收敛 limit：0 走默认，上限 1000。
// 死信 body 带着完整消息，一次吐太多会把运维接口变成内存炸弹。
func deadLetterLimit(limit int64) int64 {
	if limit <= 0 {
		return 100
	}
	if limit > 1000 {
		return 1000
	}
	return limit
}

// orderNoOf 尽力从消息体里取订单号。取不到就空着 ——
// decode_failed 的记录本来就解不出来，这是预期情况，不是错误。
func orderNoOf(body string) string {
	var msg model.OrderMessage
	if err := json.Unmarshal([]byte(body), &msg); err != nil {
		return ""
	}
	return msg.OrderNo
}
