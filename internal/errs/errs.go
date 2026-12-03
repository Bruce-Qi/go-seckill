// Package errs 定义统一的业务错误码。
// 约定：所有可预期的业务失败（活动未开始、库存不足、超限购、重复请求…）
// 都必须走这里，HTTP 层返回 200 + 业务码，绝不返回 5xx。
package errs

import "fmt"

type Code int

const (
	CodeOK Code = 0

	CodeBadRequest         Code = 1001 // 参数错误
	CodeActivityNotFound   Code = 1002 // 活动不存在
	CodeActivityNotStarted Code = 1003 // 活动未开始
	CodeActivityEnded      Code = 1004 // 活动已结束
	CodeSoldOut            Code = 1005 // 库存不足
	CodeLimitExceeded      Code = 1006 // 超过限购数量
	CodeTooFrequent        Code = 1007 // 请求过于频繁（限流）
	CodeOrderNotFound      Code = 1008 // 订单不存在
	CodeOrderState         Code = 1009 // 订单状态不允许该操作
	CodeDegraded           Code = 1010 // 依赖不可用，已降级
	CodeUnauthorized       Code = 1011 // 运维接口鉴权失败
	CodeOrderNoConflict    Code = 1098 // 订单号撞车（同号不同单），必须报错而不是静默丢单
	CodeInternal           Code = 1099 // 兜底
)

type Error struct {
	Code Code
	Msg  string
}

func (e *Error) Error() string { return fmt.Sprintf("[%d] %s", e.Code, e.Msg) }

func New(c Code, msg string) *Error { return &Error{Code: c, Msg: msg} }

var (
	ErrBadRequest         = New(CodeBadRequest, "参数错误")
	ErrActivityNotFound   = New(CodeActivityNotFound, "活动不存在")
	ErrActivityNotStarted = New(CodeActivityNotStarted, "活动还没开始")
	ErrActivityEnded      = New(CodeActivityEnded, "活动已经结束")
	ErrSoldOut            = New(CodeSoldOut, "已经抢完了")
	ErrLimitExceeded      = New(CodeLimitExceeded, "超过限购数量")
	ErrTooFrequent        = New(CodeTooFrequent, "操作太快了，请稍后再试")
	ErrOrderNotFound      = New(CodeOrderNotFound, "订单不存在")
	ErrOrderState         = New(CodeOrderState, "订单状态不允许该操作")
	ErrDegraded           = New(CodeDegraded, "服务繁忙，请稍后再试")
	ErrUnauthorized       = New(CodeUnauthorized, "运维接口需要有效的 Authorization: Bearer <token>")
	ErrOrderNoConflict    = New(CodeOrderNoConflict, "订单号冲突，请重试")
	ErrInternal           = New(CodeInternal, "系统内部错误")
)

// As 把任意 error 归一成业务错误；未知错误一律收敛成 ErrInternal，
// 保证 HTTP 层永远拿得到一个业务码。
func As(err error) *Error {
	if err == nil {
		return nil
	}
	if be, ok := err.(*Error); ok {
		return be
	}
	return ErrInternal
}
