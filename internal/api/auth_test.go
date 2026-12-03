package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bruce/go-seckill/internal/errs"
)

// 够长，免得哪天给 token 加个长度下限时这些用例跟着一起红。
const testAdminToken = "test-admin-token-0123456789"

// authServer 故意把 svc 传 nil。鉴权这一层永远不该走到业务里 ——
// 真要漏了一条路由，nil svc 会当场炸，而不是安静地把数据返回去。
// 这是个绊线，不是偷懒。
func authServer(t *testing.T, token string) *httptest.Server {
	t.Helper()
	srv := NewServer(nil, &fakeDLQ{}, token, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return ts
}

// decodeEnvelope 解统一响应体。容忍非 JSON 的 body：/admin 下未注册的路径
// 落到 http.ServeMux 自己的 404，返回的是纯文本。那种情况只看状态码。
func decodeEnvelope(t *testing.T, r io.Reader) envelope {
	t.Helper()
	raw, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return envelope{}
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("decode %q: %v", raw, err)
	}
	return env
}

// request 直接指定 Authorization 头（空字符串表示不带），返回状态码和响应头。
func request(t *testing.T, method, url, authHeader string) (*http.Response, envelope) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// 鉴权漏了的话 nil svc 会 panic，连接直接断，错误长这样。
		t.Fatalf("%s %s: %v（鉴权可能没拦住，请求打到业务层了）", method, url, err)
	}
	defer resp.Body.Close()
	env := decodeEnvelope(t, resp.Body)
	return resp, env
}

// adminRoutes 列出所有运维接口。新加一条忘了加到这里，
// 下面这组用例就盖不住它 —— 所以这份清单要和 Routes() 里的注册一一对应。
var adminRoutes = []struct {
	method string
	path   string
}{
	{http.MethodPost, "/api/v1/admin/activities"},
	{http.MethodGet, "/api/v1/admin/activities/7/stock"},
	{http.MethodGet, "/api/v1/admin/deadletters"},
}

func TestAdminRoutesRejectMissingToken(t *testing.T) {
	ts := authServer(t, testAdminToken)
	for _, rt := range adminRoutes {
		resp, env := request(t, rt.method, ts.URL+rt.path, "")
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s %s: status=%d，期望 401", rt.method, rt.path, resp.StatusCode)
		}
		if env.Code != int(errs.CodeUnauthorized) {
			t.Errorf("%s %s: code=%d，期望 %d", rt.method, rt.path, env.Code, errs.CodeUnauthorized)
		}
		// 401 得告诉对方该怎么带凭证，否则运维只能猜。
		if got := resp.Header.Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer") {
			t.Errorf("%s %s: WWW-Authenticate=%q", rt.method, rt.path, got)
		}
		// 响应里不能夹带任何业务数据
		if len(env.Data) != 0 {
			t.Errorf("%s %s: 401 还带了 data=%s", rt.method, rt.path, env.Data)
		}
	}
}

func TestAdminRoutesRejectWrongToken(t *testing.T) {
	ts := authServer(t, testAdminToken)
	bad := []string{
		"Bearer " + testAdminToken + "x",                   // 多一位
		"Bearer " + testAdminToken[:len(testAdminToken)-1], // 少一位
		"Bearer " + strings.ToUpper(testAdminToken),        // 大小写不同
		"Bearer ",                   // 空 token
		testAdminToken,              // 裸 token，没有 scheme
		"Basic " + testAdminToken,   // 换了个 scheme
		"Bearer  " + testAdminToken, // 多一个空格
	}
	for _, h := range bad {
		resp, env := request(t, http.MethodGet, ts.URL+"/api/v1/admin/deadletters", h)
		if resp.StatusCode != http.StatusUnauthorized || env.Code != int(errs.CodeUnauthorized) {
			t.Errorf("Authorization=%q 被放过了: status=%d code=%d", h, resp.StatusCode, env.Code)
		}
	}
}

func TestAdminRoutesAcceptBearerToken(t *testing.T) {
	ts := authServer(t, testAdminToken)
	// 只打查死信这条：它不碰 svc，能一路跑到 handler 里。
	resp, env := request(t, http.MethodGet, ts.URL+"/api/v1/admin/deadletters",
		"Bearer "+testAdminToken)
	if resp.StatusCode != http.StatusOK || env.Code != 0 {
		t.Fatalf("带了正确 token 还是进不去: status=%d code=%d msg=%s", resp.StatusCode, env.Code, env.Msg)
	}
}

// scheme 按 RFC 6750 是大小写不敏感的，但 token 本身必须严格一致。
func TestAdminAuthSchemeIsCaseInsensitive(t *testing.T) {
	ts := authServer(t, testAdminToken)
	for _, scheme := range []string{"bearer ", "BEARER ", "BeArEr "} {
		resp, env := request(t, http.MethodGet, ts.URL+"/api/v1/admin/deadletters",
			scheme+testAdminToken)
		if resp.StatusCode != http.StatusOK || env.Code != 0 {
			t.Errorf("scheme=%q 被拒了: status=%d code=%d", scheme, resp.StatusCode, env.Code)
		}
	}
}

// 没配 token 时必须锁死，而不是放开。这是整个 auth.go 存在的理由，
// 也是最容易在重构里被"顺手改成默认放行"的一行。
func TestAdminLockedWhenTokenUnset(t *testing.T) {
	ts := authServer(t, "")
	for _, rt := range adminRoutes {
		// 连空 token 都试一遍：不能让调用方靠猜一个空密钥把门打开。
		for _, h := range []string{"", "Bearer ", "Bearer anything"} {
			resp, env := request(t, rt.method, ts.URL+rt.path, h)
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("%s %s auth=%q: status=%d，期望 503", rt.method, rt.path, h, resp.StatusCode)
			}
			if env.Code != int(errs.CodeDegraded) {
				t.Errorf("%s %s auth=%q: code=%d，期望 %d", rt.method, rt.path, h, env.Code, errs.CodeDegraded)
			}
		}
	}
}

// 密钥不能走 URL：query 会进 access log、Referer 和浏览器历史。
func TestAdminAuthRejectsTokenInQueryParam(t *testing.T) {
	ts := authServer(t, testAdminToken)
	for _, q := range []string{"?token=" + testAdminToken, "?access_token=" + testAdminToken} {
		resp, env := request(t, http.MethodGet, ts.URL+"/api/v1/admin/deadletters"+q, "")
		if resp.StatusCode != http.StatusUnauthorized || env.Code != int(errs.CodeUnauthorized) {
			t.Errorf("%s 被放过了: status=%d code=%d", q, resp.StatusCode, env.Code)
		}
	}
}

// /admin 下不存在的路径也要先过鉴权：否则不带凭证的人能靠 404 / 405
// 的差异把运维接口有哪些给探出来。
func TestUnknownAdminPathAuthenticatesBeforeRouting(t *testing.T) {
	ts := authServer(t, testAdminToken)

	resp, env := request(t, http.MethodGet, ts.URL+"/api/v1/admin/nope", "")
	if resp.StatusCode != http.StatusUnauthorized || env.Code != int(errs.CodeUnauthorized) {
		t.Fatalf("未知运维路径没先鉴权: status=%d code=%d", resp.StatusCode, env.Code)
	}
	// 方法不对也一样：先 401，不是先 405。
	resp, _ = request(t, http.MethodDelete, ts.URL+"/api/v1/admin/deadletters", "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("方法不对的请求 status=%d，期望先 401", resp.StatusCode)
	}
	// 带上凭证之后才看得到真实的路由结果。
	resp, _ = request(t, http.MethodGet, ts.URL+"/api/v1/admin/nope", "Bearer "+testAdminToken)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("带凭证访问未知路径 status=%d，期望 404", resp.StatusCode)
	}
}

// 鉴权只能长在 /admin 上。秒杀主链路多一次字符串比较都是白加的，
// 而且用户侧根本没有这个密钥 —— 这条用例是防止哪天中间件被套到根上。
func TestPublicRoutesStayOpen(t *testing.T) {
	ts := authServer(t, testAdminToken)

	resp, env := request(t, http.MethodGet, ts.URL+"/healthz", "")
	if resp.StatusCode != http.StatusOK || env.Code != 0 {
		t.Fatalf("/healthz 被鉴权挡住了: status=%d code=%d", resp.StatusCode, env.Code)
	}

	// 下单这条只验"没被 401 挡住"：svc 是 nil，再往里走会 panic，
	// 所以这里用 nil body 让它停在参数解析那一步（400）。
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/seckill/orders", strings.NewReader("}"))
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("下单请求失败: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode == http.StatusUnauthorized {
		t.Fatalf("下单接口要求鉴权了，鉴权范围跑出 /admin 了")
	}
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("下单接口 status=%d，期望 400（坏 JSON）", resp2.StatusCode)
	}
}

// 定长比较那一步单独测一遍，不走 HTTP：
// 上面的用例证明"挡住了"，这个证明"按什么规则挡的"。
func TestAdminTokenOK(t *testing.T) {
	s := &Server{adminToken: "secret"}
	cases := []struct {
		header string
		want   bool
	}{
		{"Bearer secret", true},
		{"bearer secret", true},
		{"Bearer secret ", false}, // 尾空格不帮忙修
		{"Bearer  secret", false},
		{"Bearer sec", false},
		{"Bearer secrets", false},
		{"secret", false},
		{"Bearer", false},
		{"", false},
	}
	for _, c := range cases {
		if got := s.adminTokenOK(c.header); got != c.want {
			t.Errorf("adminTokenOK(%q)=%v，期望 %v", c.header, got, c.want)
		}
	}
}
