package queue

import (
	"testing"
	"time"
)

var tp = topicPartition{topic: "t", partition: 0}

func deliver(tr *offsetTracker, now time.Time, offsets ...int64) {
	for _, o := range offsets {
		tr.delivered(tp, o, 7, now)
	}
}

func wantCommit(t *testing.T, tr *offsetTracker, want int64) {
	t.Helper()
	m := tr.commits()
	got, ok := m[tp]
	if want < 0 {
		if ok {
			t.Fatalf("不该有待提交位点，却拿到 %d", got.Offset)
		}
		return
	}
	if !ok {
		t.Fatalf("期望待提交位点 %d，却没有", want)
	}
	if got.Offset != want {
		t.Fatalf("待提交位点 = %d, 期望 %d", got.Offset, want)
	}
}

// 顺序 ack：水位一路推到底。
func TestWatermarkAdvancesInOrder(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 10, 11, 12)
	for _, o := range []int64{10, 11, 12} {
		tr.ack(tp, o, 7)
	}
	// 提交位点是"下一条要消费的"，所以确认到 12 之后提交 13
	wantCommit(t, tr, 13)
}

// 核心场景：中间那条没 ack（落库失败），水位必须停在空洞处，
// 绝不能因为后面的消息 ack 了就把它跳过去 —— 那就是丢单。
func TestWatermarkStopsAtGap(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 10, 11, 12, 13)
	tr.ack(tp, 10, 7)
	tr.ack(tp, 12, 7) // 11 处理失败，没有 ack
	tr.ack(tp, 13, 7)

	wantCommit(t, tr, 11) // 只能提交到 11，也就是"11 还没做完"
}

// 空洞补上之后，水位要一次性跳过所有早先攒下的 ack。
func TestWatermarkJumpsAfterGapFilled(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 10, 11, 12, 13)
	tr.ack(tp, 10, 7)
	tr.ack(tp, 12, 7)
	tr.ack(tp, 13, 7)
	wantCommit(t, tr, 11)

	tr.ack(tp, 11, 7) // 重投后成功
	wantCommit(t, tr, 14)
}

// 提交失败不能丢掉"待提交"这件事，下一轮还要再报出来。
func TestCommitRetriedUntilMarked(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 0, 1)
	tr.ack(tp, 0, 7)
	tr.ack(tp, 1, 7)

	wantCommit(t, tr, 2)
	wantCommit(t, tr, 2) // 没 markCommitted，必须还在

	tr.markCommitted(map[topicPartition]ackedOffset{tp: {Offset: 2, Epoch: 7}})
	wantCommit(t, tr, -1) // 确认提交后就不再重复提交
}

// 重复 ack（seek 重放带回来的旧消息）不能让水位后退。
func TestDuplicateAckNeverRewindsWatermark(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 5, 6, 7)
	for _, o := range []int64{5, 6, 7} {
		tr.ack(tp, o, 7)
	}
	wantCommit(t, tr, 8)
	tr.markCommitted(map[topicPartition]ackedOffset{tp: {Offset: 8, Epoch: 7}})

	// seek 回去重放，又把 5、6 投了一遍并重复 ack
	deliver(tr, now, 5, 6)
	tr.ack(tp, 5, 7)
	tr.ack(tp, 6, 7)
	wantCommit(t, tr, -1) // 水位没变，也不需要重复提交
}

// 卡住的分区要被识别出来，seek 目标就是当前水位。
func TestStuckDetection(t *testing.T) {
	tr := newOffsetTracker()
	base := time.Now()
	deliver(tr, base, 10, 11, 12)
	tr.ack(tp, 10, 7)
	// 11、12 投出去了没回音

	if got := tr.stuck(time.Minute, base.Add(30*time.Second)); len(got) != 0 {
		t.Fatalf("还没到 minIdle 就报卡住: %v", got)
	}
	got := tr.stuck(time.Minute, base.Add(2*time.Minute))
	if len(got) != 1 || got[tp].Offset != 11 {
		t.Fatalf("stuck = %v, 期望分区 seek 回 11", got)
	}

	// 全部确认之后不该再报卡住
	tr.ack(tp, 11, 7)
	tr.ack(tp, 12, 7)
	if got := tr.stuck(time.Minute, base.Add(2*time.Minute)); len(got) != 0 {
		t.Fatalf("已全部确认却仍报卡住: %v", got)
	}
}

// 多个分区各自独立推进，互不影响。
func TestPartitionsAreIndependent(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	a := topicPartition{topic: "t", partition: 0}
	b := topicPartition{topic: "t", partition: 1}

	tr.delivered(a, 0, 1, now)
	tr.delivered(b, 100, 1, now)
	tr.ack(a, 0, 1)
	// b 不 ack

	m := tr.commits()
	if m[a].Offset != 1 {
		t.Fatalf("分区 0 待提交 = %d, 期望 1", m[a].Offset)
	}
	if _, ok := m[b]; ok {
		t.Fatalf("分区 1 没有任何确认，不该有待提交位点")
	}
}

// 水位要带上 leader epoch，Kafka 靠它做日志截断检测。
func TestEpochFollowsWatermark(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 0, 1)
	tr.ack(tp, 0, 3)
	tr.ack(tp, 1, 9)
	if got := tr.commits()[tp]; got.Epoch != 9 {
		t.Fatalf("epoch = %d, 期望 9（水位最后一条的 epoch）", got.Epoch)
	}
}

// 分区被 rebalance 拿走后状态要清掉，否则会用旧水位去提交别人的分区。
func TestForgetDropsPartition(t *testing.T) {
	tr := newOffsetTracker()
	now := time.Now()
	deliver(tr, now, 0)
	tr.ack(tp, 0, 1)
	wantCommit(t, tr, 1)
	tr.forget(tp)
	wantCommit(t, tr, -1)
}

// 重试次数必须跨 seek 累计。rewind 只清 inflight，不清 attempts；
// 否则每次回退重投都把计数抹掉，"重试 N 次后转死信"永远触发不了。
func TestAttemptsSurviveRewind(t *testing.T) {
	tr := newOffsetTracker()
	tp := topicPartition{topic: "t", partition: 0}
	now := time.Now()

	for want := 1; want <= 4; want++ {
		got, done := tr.delivered(tp, 100, 1, now)
		if done {
			t.Fatalf("第 %d 次投递被当成已确认", want)
		}
		if got != want {
			t.Fatalf("第 %d 次投递返回 attempts=%d，期望 %d", want, got, want)
		}
		tr.rewind(tp) // 模拟 Claim 登记 seek 后的重投
	}
}

// 空洞之后那些已经 ack 的消息会跟着 seek 一起被重放。
// 它们必须被识别成"已确认"：既不能再交给业务，更不能计入重试次数，
// 否则一条健康的消息会因为前面有空洞而被误判成毒消息。
func TestReplayedAckedOffsetIsNotCounted(t *testing.T) {
	tr := newOffsetTracker()
	tp := topicPartition{topic: "t", partition: 0}
	now := time.Now()

	tr.delivered(tp, 10, 1, now) // 这条故意不 ack，制造空洞
	tr.delivered(tp, 11, 1, now)
	tr.ack(tp, 11, 1) // 已 ack，但卡在空洞后面

	// 回退重投会把 10 和 11 都带回来
	tr.rewind(tp)
	if n, done := tr.delivered(tp, 10, 1, now); done || n != 2 {
		t.Fatalf("空洞那条应该重新投递并计数 2，实际 n=%d done=%v", n, done)
	}
	for i := 0; i < 5; i++ {
		if n, done := tr.delivered(tp, 11, 1, now); !done || n != 0 {
			t.Fatalf("已 ack 的 11 应当被跳过，实际 n=%d done=%v", n, done)
		}
	}

	// 空洞补齐后水位跳到 12，此时再重放 11 依然算已确认
	tr.ack(tp, 10, 1)
	if c := tr.commits()[tp]; c.Offset != 12 {
		t.Fatalf("水位应推进到 12，实际 %d", c.Offset)
	}
	if n, done := tr.delivered(tp, 11, 1, now); !done || n != 0 {
		t.Fatalf("水位已越过 11，应当跳过，实际 n=%d done=%v", n, done)
	}
}

// 水位越过某个位点后，它的重试计数要释放掉，不能无限涨。
func TestAttemptsPrunedAfterWatermarkPasses(t *testing.T) {
	tr := newOffsetTracker()
	tp := topicPartition{topic: "t", partition: 0}
	now := time.Now()

	tr.delivered(tp, 0, 1, now)
	tr.delivered(tp, 0, 1, now)
	tr.ack(tp, 0, 1)

	tr.mu.Lock()
	n := len(tr.parts[tp].attempts)
	tr.mu.Unlock()
	if n != 0 {
		t.Fatalf("水位越过后 attempts 应被清掉，实际还留着 %d 条", n)
	}
}
