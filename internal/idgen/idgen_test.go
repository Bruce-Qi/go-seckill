package idgen

import "testing"

func TestOrderNoUniqueAndMonotonic(t *testing.T) {
	g := New(1)
	const n = 100000
	seen := make(map[int64]struct{}, n)
	var last int64
	for i := 0; i < n; i++ {
		id := g.NextID()
		if _, dup := seen[id]; dup {
			t.Fatalf("第 %d 个 ID 重复: %d", i, id)
		}
		seen[id] = struct{}{}
		if last != 0 && id <= last {
			t.Fatalf("ID 不单调: %d <= %d", id, last)
		}
		last = id
	}
}

// 进程在同一毫秒内重启，新进程绝不能发出和重启前相同的订单号。
// 这是真实踩到过的坑：订单号撞车后落库被唯一索引吞掉，
// 库存已经扣了，订单却凭空消失。
func TestRestartWithinSameMillisecondNeverCollides(t *testing.T) {
	const rounds, perRound = 50, 20
	seen := map[int64]int{}
	for r := 0; r < rounds; r++ {
		// 同一个 nodeID，紧挨着重建发号器，模拟进程快速重启
		g := New(1)
		for i := 0; i < perRound; i++ {
			id := g.NextID()
			if prev, dup := seen[id]; dup {
				t.Fatalf("第 %d 轮重启发出了重启前已用过的 ID %d（上次在第 %d 轮）", r, id, prev)
			}
			seen[id] = r
		}
	}
}

func TestDifferentNodesNeverCollide(t *testing.T) {
	a, b := New(1), New(2)
	seen := map[int64]struct{}{}
	for i := 0; i < 2000; i++ {
		for _, id := range []int64{a.NextID(), b.NextID()} {
			if _, dup := seen[id]; dup {
				t.Fatalf("不同 node 发出了相同 ID %d", id)
			}
			seen[id] = struct{}{}
		}
	}
}
