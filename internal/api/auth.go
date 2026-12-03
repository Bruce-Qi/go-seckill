package api

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/bruce/go-seckill/internal/errs"
)

// 运维接口的鉴权。整个文件只有一条规则值得记：没配 token 就全部锁死，
// 而不是全部放开。
//
// 这和系统其他地方的降级原则是同一条 —— 降级只能往"少卖"偏，不能往"超卖"偏。
// 安全上的对应物就是：配置错了只能往"谁都进不去"偏，不能往"谁都进得去"偏。
// 忘配环境变量是最常见的部署事故，而 /admin 这几个接口能建活动、能看到
// user_id 和完整的下单消息体，fail-open 一次就是一次数据泄露；fail-closed
// 一次只是运维自己进不去，看一眼日志就知道该补什么。
//
// 刻意没做的事：
//   - 不支持 ?token=xxx。URL 会进 access log、进 Referer、进浏览器历史，
//     等于把密钥抄送给链路上每一个中间环节。只认请求头。
//   - 不做多用户 / 多角色。这是运维面不是业务面，一个共享密钥够用；
//     真要分人分权该放到网关上，而不是在这里长出一套 RBAC。
//   - 不对鉴权失败做限流。这几个接口本来就不该暴露在公网，真要防爆破
//     得在网关层做；在这里补一个只会给人"已经防住了"的错觉。
const bearerPrefix = "Bearer "

// requireAdmin 包住整个 /admin 子路由，而不是包每个 handler：
// 以后新加的运维接口自动就是受保护的，不会因为谁忘了套一层而裸奔。
func (s *Server) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.adminToken == "" {
			// 没配就锁死，而且给 503 而不是 401：这不是调用方送错了凭证，
			// 是这台服务自己缺配置，状态码要让运维一眼看出问题在哪边。
			s.log.Error("/admin 被访问但没配 SK_ADMIN_TOKEN，已拒绝", "path", r.URL.Path)
			writeErr(w, errs.New(errs.CodeDegraded, "运维接口未配置 SK_ADMIN_TOKEN，已锁闭"))
			return
		}
		if !s.adminTokenOK(r.Header.Get("Authorization")) {
			// 不记录对方送来的 token：日志会被转发、归档、共享，
			// 真密钥和拼错一位的密钥都不该落在里面。只记谁来的、敲了哪个门。
			s.log.Warn("运维接口鉴权失败", "path", r.URL.Path, "remote", r.RemoteAddr)
			w.Header().Set("WWW-Authenticate", `Bearer realm="seckill-admin"`)
			writeErr(w, errs.ErrUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// adminTokenOK 校验 Authorization 头。认 "Bearer <token>"，
// scheme 按 RFC 6750 大小写不敏感，token 本身严格比对 ——
// 不 TrimSpace：带了尾空格的配置应该当场失败，而不是悄悄被修好，
// 否则两份不一样的配置会都能用，下次换密钥时没人说得清哪份是真的。
func (s *Server) adminTokenOK(header string) bool {
	if len(header) <= len(bearerPrefix) ||
		!strings.EqualFold(header[:len(bearerPrefix)], bearerPrefix) {
		return false
	}
	got := header[len(bearerPrefix):]
	// 定长比较。按字节短路的 == 会把"前几位猜对了"透给计时攻击。
	// 长度还是会泄露（长度不等直接返回 0），但密钥的长度不是秘密，内容才是。
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.adminToken)) == 1
}
