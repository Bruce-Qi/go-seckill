// Package idgen 轻量雪花 ID：订单号在扣减库存之前就生成，
// 这样同一个 request_id 的重试永远拿到同一个订单号。
package idgen

import (
	"strconv"
	"sync"
	"time"
)

const epoch int64 = 1735689600000 // 2025-01-01 00:00:00 UTC

const (
	seqBits   = 12
	nodeBits  = 10
	seqMask   = (1 << seqBits) - 1
	nodeMask  = (1 << nodeBits) - 1
	nodeShift = seqBits
	timeShift = seqBits + nodeBits
)

type Generator struct {
	mu     sync.Mutex
	nodeID int64
	// bootMs 是进程启动的那一毫秒。发号前必须等时钟跨过它，
	// 这样本进程发出的 ID 一定落在"上一个同 nodeID 进程最后一个 ID"之后的毫秒里。
	// 没有这道保证，进程在同一毫秒内重启会把序列号从 0 重新发一遍，
	// 发出和重启前完全相同的订单号 —— 落库时被唯一索引吞掉，库存扣了订单却凭空消失。
	bootMs int64
	lastMs int64
	seq    int64
}

func New(nodeID int64) *Generator {
	return &Generator{
		nodeID: nodeID & nodeMask,
		bootMs: time.Now().UnixMilli(),
	}
}

func (g *Generator) NextID() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.waitPast(g.bootMs)
	if now == g.lastMs {
		g.seq++
		if g.seq > seqMask {
			// 本毫秒发满了，等下一毫秒。
			now = g.waitPast(g.lastMs)
			g.seq = 0
		}
	} else {
		g.seq = 0
	}
	g.lastMs = now
	return ((now - epoch) << timeShift) | (g.nodeID << nodeShift) | g.seq
}

// waitPast 自旋等到时钟严格大于 ms。只会在进程刚启动、
// 或某一毫秒内发号发满时触发，最多等 1 毫秒。
func (g *Generator) waitPast(ms int64) int64 {
	now := time.Now().UnixMilli()
	for now <= ms {
		time.Sleep(100 * time.Microsecond)
		now = time.Now().UnixMilli()
	}
	return now
}

func (g *Generator) NextOrderNo() string {
	return "SK" + strconv.FormatInt(g.NextID(), 10)
}
