package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/bruce/go-seckill/internal/cache"
	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/redis/go-redis/v9"
)

// fakeDLQ 只验 HTTP 契约：limit 怎么传下去、错误怎么翻译成状态码。
// 两种后端真实的读取行为在 internal/queue 的用例里测。
type fakeDLQ struct {
	gotLimit int64
	page     queue.DeadLetterPage
	err      error
}

func (f *fakeDLQ) DeadLetters(_ context.Context, limit int64) (queue.DeadLetterPage, error) {
	f.gotLimit = limit
	return f.page, f.err
}

func dlqServer(t *testing.T, dlq queue.DeadLetterReader) *httptest.Server {
	t.Helper()
	// svc 传 nil：查死信这条路径不碰业务层，真有人在这里用了 svc 会直接 panic 暴露出来。
	ts := httptest.NewServer(NewServer(nil, dlq, testAdminToken,
		slog.New(slog.NewTextHandler(io.Discard, nil))).Routes())
	t.Cleanup(ts.Close)
	return ts
}

// getJSON 带着运维密钥请求 —— 查死信现在在鉴权后面。
// "不带密钥会被挡住"由 auth_test.go 负责，这里测的是接口本身的行为。
func getJSON(t *testing.T, url string) (int, envelope) {
	t.Helper()
	resp, env := request(t, http.MethodGet, url, "Bearer "+testAdminToken)
	return resp.StatusCode, env
}

func TestDeadLetterEndpointReturnsItems(t *testing.T) {
	f := &fakeDLQ{page: queue.DeadLetterPage{
		Backend: "redis",
		Name:    "sk:stream:order:dlq",
		Total:   3,
		Items: []queue.DeadLetterItem{{
			ID: "1-0", Reason: "retry_exhausted", Attempts: 5,
			Origin: "7-0", ParkedAt: "2026-12-03T10:00:00Z",
			OrderNo: "SK1", Body: `{"order_no":"SK1"}`,
		}},
	}}
	ts := dlqServer(t, f)

	status, env := getJSON(t, ts.URL+"/api/v1/admin/deadletters?limit=7")
	if status != http.StatusOK || env.Code != 0 {
		t.Fatalf("status=%d code=%d msg=%s", status, env.Code, env.Msg)
	}
	if f.gotLimit != 7 {
		t.Fatalf("limit 没传到后端：gotLimit=%d", f.gotLimit)
	}

	var page queue.DeadLetterPage
	if err := json.Unmarshal(env.Data, &page); err != nil {
		t.Fatalf("解 data: %v", err)
	}
	if page.Total != 3 || len(page.Items) != 1 {
		t.Fatalf("返回体不对: %+v", page)
	}
	// 这几个字段是运维唯一的线索，序列化时掉一个都不行
	it := page.Items[0]
	if it.OrderNo != "SK1" || it.Reason != "retry_exhausted" ||
		it.Attempts != 5 || it.Body == "" || it.Origin == "" || it.ParkedAt == "" {
		t.Fatalf("字段丢失: %+v", it)
	}
}

// 不带 limit 时原样传 0 下去，由后端统一收敛默认值 ——
// 别在 HTTP 层和队列层各写一份默认值，迟早对不上。
func TestDeadLetterEndpointPassesZeroLimit(t *testing.T) {
	f := &fakeDLQ{}
	ts := dlqServer(t, f)

	if status, env := getJSON(t, ts.URL+"/api/v1/admin/deadletters"); status != http.StatusOK || env.Code != 0 {
		t.Fatalf("status=%d code=%d", status, env.Code)
	}
	if f.gotLimit != 0 {
		t.Fatalf("gotLimit=%d，期望 0", f.gotLimit)
	}
}

// 后端不支持查死信时要明确说"不支持"，不能让接口 panic 或者假装死信是空的。
// 假装为空最危险：运维会以为没出事。
func TestDeadLetterEndpointUnsupportedBackend(t *testing.T) {
	ts := dlqServer(t, nil)

	status, env := getJSON(t, ts.URL+"/api/v1/admin/deadletters")
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status=%d，期望 503", status)
	}
	if env.Code != int(errs.CodeDegraded) {
		t.Fatalf("code=%d，期望 %d", env.Code, errs.CodeDegraded)
	}
}

// Redis / Kafka 读不动的时候给 503：这是依赖故障，要能被监控抓到，
// 不能收敛成 200 + 空列表。
func TestDeadLetterEndpointBackendError(t *testing.T) {
	ts := dlqServer(t, &fakeDLQ{err: errors.New("broker 挂了")})

	status, env := getJSON(t, ts.URL+"/api/v1/admin/deadletters")
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status=%d，期望 503", status)
	}
	if env.Code != int(errs.CodeDegraded) {
		t.Fatalf("code=%d，期望 %d", env.Code, errs.CodeDegraded)
	}
}

// 上面几个用例用的是假后端，只测 HTTP 契约。这一个把真实的 Redis Stream 队列
// 接到真实的路由上走一遍：消息真的进死信，再真的从接口里读出来。
// 少了它，"接口能查到死信"这句话在整条链路上是没验过的。
func TestDeadLetterEndpointOverRealStreamQueue(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx := context.Background()

	q := queue.NewStreamQueueWith(rdb, queue.StreamOptions{
		MaxAttempts: 2,
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("ensure group: %v", err)
	}
	ts := dlqServer(t, q)

	// 一条解不出来的消息：Consume 时就该直接转死信，不用等次数耗尽
	const garbage = `{"order_no":`
	if err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: cache.OrderStream,
		Values: map[string]interface{}{"body": garbage},
	}).Err(); err != nil {
		t.Fatalf("写坏消息: %v", err)
	}
	if _, err := q.Consume(ctx, "c1", 10); err != nil {
		t.Fatalf("consume: %v", err)
	}

	status, env := getJSON(t, ts.URL+"/api/v1/admin/deadletters?limit=50")
	if status != http.StatusOK || env.Code != 0 {
		t.Fatalf("status=%d code=%d msg=%s", status, env.Code, env.Msg)
	}
	var page queue.DeadLetterPage
	if err := json.Unmarshal(env.Data, &page); err != nil {
		t.Fatalf("解 data: %v", err)
	}
	if page.Backend != "redis" || page.Name != cache.OrderDeadLetterStream {
		t.Fatalf("后端信息不对: %+v", page)
	}
	if page.Total != 1 || len(page.Items) != 1 {
		t.Fatalf("Total=%d Items=%d，期望都是 1", page.Total, len(page.Items))
	}
	it := page.Items[0]
	if it.Reason != "decode_failed" {
		t.Fatalf("reason=%q，期望 decode_failed", it.Reason)
	}
	if it.Body != garbage {
		t.Fatalf("body=%q，期望原样保留 %q", it.Body, garbage)
	}
	if it.ID == "" || it.Origin == "" || it.ParkedAt == "" {
		t.Fatalf("溯源字段缺失: %+v", it)
	}
}
