// Package api HTTP 层。所有可预期的业务失败都返回 200 + 业务码，
// 只有参数错误(400)、运维接口鉴权失败(401)和依赖不可用(503)用 HTTP 状态
// 表达 —— 这三种都不是业务结果，而是"这个请求根本没进到业务里"。不存在 500。
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
	"github.com/bruce/go-seckill/internal/queue"
	"github.com/bruce/go-seckill/internal/seckill"
)

type Server struct {
	svc *seckill.Service
	// dlq 查死信用，可以为 nil（后端不支持时接口返回"已降级"而不是崩）。
	dlq queue.DeadLetterReader
	// adminToken 运维接口的共享密钥。空字符串 = 锁死 /admin，不是放开，
	// 原因见 auth.go 顶部。
	adminToken string
	log        *slog.Logger
}

// NewServer 的 adminToken 是必填位置参数，不是可选项 ——
// 以后多一个装配入口，写的人必须当场决定它从哪来，不能默默漏掉。
func NewServer(svc *seckill.Service, dlq queue.DeadLetterReader, adminToken string, log *slog.Logger) *Server {
	return &Server{svc: svc, dlq: dlq, adminToken: adminToken, log: log}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeOK(w, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /api/v1/seckill/orders", s.placeOrder)
	mux.HandleFunc("GET /api/v1/orders", s.listOrders)
	mux.HandleFunc("GET /api/v1/orders/{orderNo}", s.getOrder)
	mux.HandleFunc("POST /api/v1/orders/{orderNo}/pay", s.pay)

	// 运维面全部挂在子路由上，再整体套一层鉴权。注册的是完整路径：
	// http.ServeMux 不会帮你剥前缀。
	admin := http.NewServeMux()
	admin.HandleFunc("POST /api/v1/admin/activities", s.createActivity)
	admin.HandleFunc("GET /api/v1/admin/activities/{id}/stock", s.stockInfo)
	admin.HandleFunc("GET /api/v1/admin/deadletters", s.deadLetters)

	// 外层这条不带 method：任何方法、任何 /admin 下的路径都先过鉴权，
	// 再由子路由去判 404 / 405。反过来的话，不带凭证的人能靠
	// 404 和 405 的差异把运维接口有哪些探出来。
	mux.Handle("/api/v1/admin/", s.requireAdmin(admin))
	return mux
}

type resp struct {
	Code int         `json:"code"`
	Msg  string      `json:"msg"`
	Data interface{} `json:"data,omitempty"`
}

func writeOK(w http.ResponseWriter, data interface{}) {
	writeJSON(w, http.StatusOK, resp{Code: 0, Msg: "ok", Data: data})
}

func writeErr(w http.ResponseWriter, err error) {
	be := errs.As(err)
	status := http.StatusOK
	switch be.Code {
	case errs.CodeBadRequest:
		status = http.StatusBadRequest
	case errs.CodeUnauthorized:
		status = http.StatusUnauthorized
	case errs.CodeDegraded:
		status = http.StatusServiceUnavailable
	case errs.CodeInternal:
		status = http.StatusInternalServerError
	}
	writeJSON(w, status, resp{Code: int(be.Code), Msg: be.Msg})
}

func writeJSON(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (s *Server) placeOrder(w http.ResponseWriter, r *http.Request) {
	var req seckill.PlaceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, errs.ErrBadRequest)
		return
	}
	res, err := s.svc.PlaceOrder(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, res)
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.GetOrder(r.Context(), r.PathValue("orderNo"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, o)
}

func (s *Server) listOrders(w http.ResponseWriter, r *http.Request) {
	userID, _ := strconv.ParseInt(r.URL.Query().Get("user_id"), 10, 64)
	list, err := s.svc.ListOrders(r.Context(), userID)
	if err != nil {
		writeErr(w, err)
		return
	}
	if list == nil {
		list = []*model.Order{}
	}
	writeOK(w, list)
}

func (s *Server) pay(w http.ResponseWriter, r *http.Request) {
	o, err := s.svc.Pay(r.Context(), r.PathValue("orderNo"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, o)
}

type createActivityReq struct {
	Title        string `json:"title"`
	SKU          string `json:"sku"`
	TotalStock   int64  `json:"total_stock"`
	PerUserLimit int64  `json:"per_user_limit"`
	PriceCents   int64  `json:"price_cents"`
	StartAt      string `json:"start_at"` // RFC3339，留空表示立刻开始
	EndAt        string `json:"end_at"`   // RFC3339，留空表示 1 小时后结束
}

func (s *Server) createActivity(w http.ResponseWriter, r *http.Request) {
	var req createActivityReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, errs.ErrBadRequest)
		return
	}
	now := time.Now()
	start, end := now, now.Add(time.Hour)
	if req.StartAt != "" {
		t, err := time.Parse(time.RFC3339, req.StartAt)
		if err != nil {
			writeErr(w, errs.ErrBadRequest)
			return
		}
		start = t
	}
	if req.EndAt != "" {
		t, err := time.Parse(time.RFC3339, req.EndAt)
		if err != nil {
			writeErr(w, errs.ErrBadRequest)
			return
		}
		end = t
	}
	if req.PerUserLimit <= 0 {
		req.PerUserLimit = 1
	}
	a := &model.Activity{
		Title: req.Title, SKU: req.SKU, TotalStock: req.TotalStock,
		PerUserLimit: req.PerUserLimit, PriceCents: req.PriceCents,
		StartAt: start, EndAt: end,
	}
	out, err := s.svc.CreateActivity(r.Context(), a)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, out)
}

func (s *Server) stockInfo(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, errs.ErrBadRequest)
		return
	}
	info, err := s.svc.StockInfo(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, info)
}

// deadLetters 查死信。只读 —— 不提供重放，原因见 queue/deadletter.go 顶部的注释。
//
// 返回体里带着原始消息（user_id、order_no 都在里面），所以这条路由和整个
// /admin 一样挂在 requireAdmin 后面。共享密钥只是最低一道门，
// 真实部署仍然该把它关在内网或网关后面 —— 密钥会泄露，网络边界不会。
func (s *Server) deadLetters(w http.ResponseWriter, r *http.Request) {
	if s.dlq == nil {
		writeErr(w, errs.New(errs.CodeDegraded, "当前队列后端不支持查死信"))
		return
	}
	limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)

	// 查死信要落到 Redis / Kafka 上，给它一个上限，别让运维接口把请求挂死。
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	page, err := s.dlq.DeadLetters(ctx, limit)
	if err != nil {
		// 查不到死信是依赖不可用，不是业务失败，所以给 503 让监控能看见。
		s.log.Error("查死信失败", "err", err)
		writeErr(w, errs.New(errs.CodeDegraded, "死信查询暂时不可用"))
		return
	}
	writeOK(w, page)
}
