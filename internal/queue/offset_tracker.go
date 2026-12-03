package queue

import (
	"sync"
	"time"
)

// Kafka 没有"单条 ack"这回事，只有"提交到某个位点"——提交 N 意味着 N 之前的全部完成。
// 而落库 worker 会**故意不 ack** 失败的消息，等它重投（见 OrderWorker.handle）。
// 如果照着"已 ack 的最大位点"去提交，那条失败的消息就被一笔带过了 —— 库存扣了，订单丢了。
//
// offsetTracker 把单条 ack 翻译成"连续水位"：只提交到第一个空洞之前，
// 空洞之后的 ack 先记着、不提交。语义上和 Redis Stream 的 PEL 等价：
// 没确认的消息不会被跳过，重启或 rebalance 之后会重新投递。
//
// 代价是一条始终失败的消息会卡住它所在分区的位点推进。这是 Kafka 单水位模型的固有性质，
// 任何客户端都一样；解法是重试若干次后投死信队列，然后 ack 掉让位点过去。
type topicPartition struct {
	topic     string
	partition int32
}

// ackedOffset 是要提交的位点和它的 leader epoch（epoch 用于 Kafka 的日志截断检测）。
type ackedOffset struct {
	Offset int64
	Epoch  int32
}

type partState struct {
	// next：所有 < next 的位点都已确认，这就是可以安全提交的位点。
	next  int64
	epoch int32
	// committed：已经成功提交给 Kafka 的位点。next != committed 才需要再提交，
	// 提交失败时不会丢掉"待提交"这件事，下一轮会重试。
	committed int64
	started   bool

	acked    map[int64]int32     // 已 ack 但前面还有空洞：offset -> leader epoch
	inflight map[int64]time.Time // 已投递未 ack：offset -> 投递时间
	// attempts：这条消息累计投给业务几次。seek 重放不清零（rewind 只清 inflight），
	// 否则"重试 N 次后转死信"永远数不满 —— 每次 seek 都会把计数抹掉。
	// 水位越过该位点时才删除。
	attempts map[int64]int
}

type offsetTracker struct {
	mu    sync.Mutex
	parts map[topicPartition]*partState
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{parts: make(map[topicPartition]*partState)}
}

func (t *offsetTracker) part(tp topicPartition) *partState {
	p := t.parts[tp]
	if p == nil {
		p = &partState{
			acked:    map[int64]int32{},
			inflight: map[int64]time.Time{},
			attempts: map[int64]int{},
		}
		t.parts[tp] = p
	}
	return p
}

// delivered 记录一条消息已投递给业务处理。
//
// 返回累计投递次数（本次计在内），用于"重试 N 次后转死信"。
// 第二个返回值为 true 表示这条**已经确认过**，是 seek 重放带回来的：
// 调用方应当直接跳过，既不交给业务也不计入重试次数。
// 后者很关键 —— 空洞之后那些已 ack 的消息会跟着一起被重放，
// 如果把它们也计入重试，一条健康的消息会因为前面有空洞而被误判成毒消息。
func (t *offsetTracker) delivered(tp topicPartition, offset int64, epoch int32, now time.Time) (int, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.part(tp)
	if !p.started {
		// 第一次见到这个分区：水位从这条消息开始，committed 也设成同一个值。
		// 这样"还没确认过任何消息"时就不会去提交一个自己并没推进的位点。
		p.next = offset
		p.committed = offset
		p.started = true
	}
	if offset < p.next {
		return 0, true // 水位已经越过它了
	}
	if _, done := p.acked[offset]; done {
		return 0, true // 已 ack，只是卡在空洞后面还没提交
	}
	p.inflight[offset] = now
	p.attempts[offset]++
	return p.attempts[offset], false
}

// ack 确认一条消息，并把连续水位往前推；epoch 是该条记录的 leader epoch。
// 碰到空洞就停下 —— 这正是"不跳过未确认消息"的地方。
func (t *offsetTracker) ack(tp topicPartition, offset int64, epoch int32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.part(tp)
	delete(p.inflight, offset)
	if !p.started {
		p.next = offset
		p.committed = offset
		p.started = true
	}
	if offset < p.next {
		return // 重复 ack，水位不能后退
	}
	p.acked[offset] = epoch
	for {
		e, ok := p.acked[p.next]
		if !ok {
			break // 碰到空洞，停下
		}
		delete(p.acked, p.next)
		delete(p.attempts, p.next)
		p.epoch = e
		p.next++
	}
}

// commits 返回需要提交的分区水位。不清状态 —— 提交成功后由 markCommitted 确认，
// 这样提交失败下一轮还会重试，不会把"待提交"丢掉。
func (t *offsetTracker) commits() map[topicPartition]ackedOffset {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[topicPartition]ackedOffset)
	for tp, p := range t.parts {
		if p.started && p.next != p.committed {
			out[tp] = ackedOffset{Offset: p.next, Epoch: p.epoch}
		}
	}
	return out
}

func (t *offsetTracker) markCommitted(m map[topicPartition]ackedOffset) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for tp, off := range m {
		if p := t.parts[tp]; p != nil {
			p.committed = off.Offset
		}
	}
}

// stuck 找出卡住的分区：有消息投递出去超过 minIdle 还没 ack。
// 返回值是每个分区应该 seek 回去的位点（也就是当前水位），
// 对应 Redis Stream 里 XAUTOCLAIM 回收 PEL 的那一步。
func (t *offsetTracker) stuck(minIdle time.Duration, now time.Time) map[topicPartition]ackedOffset {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[topicPartition]ackedOffset)
	for tp, p := range t.parts {
		if !p.started {
			continue
		}
		for offset, at := range p.inflight {
			if offset >= p.next && now.Sub(at) >= minIdle {
				out[tp] = ackedOffset{Offset: p.next, Epoch: p.epoch}
				break
			}
		}
	}
	return out
}

// forget 丢掉某个分区的状态（分区被 rebalance 拿走时调用）。
func (t *offsetTracker) forget(tp topicPartition) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.parts, tp)
}

// rewind 把分区状态里"已投递未 ack"清空，用于 seek 之后重新计时。
// 注意**不清 attempts**：重试次数要跨 seek 累计，否则死信永远触发不了。
func (t *offsetTracker) rewind(tp topicPartition) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.parts[tp]; p != nil {
		p.inflight = map[int64]time.Time{}
	}
}
