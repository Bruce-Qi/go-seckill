package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/bruce/go-seckill/internal/errs"
	"github.com/bruce/go-seckill/internal/model"
	_ "github.com/go-sql-driver/mysql"
)

type MySQL struct{ db *sql.DB }

func NewMySQL(dsn string) (*MySQL, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(16)
	db.SetConnMaxLifetime(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}
	return &MySQL{db: db}, nil
}

func (s *MySQL) Close() error { return s.db.Close() }

func (s *MySQL) CreateActivity(ctx context.Context, a *model.Activity) error {
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO activities (title, sku, total_stock, per_user_limit, price_cents, start_at, end_at)
		 VALUES (?,?,?,?,?,?,?)`,
		a.Title, a.SKU, a.TotalStock, a.PerUserLimit, a.PriceCents, a.StartAt, a.EndAt)
	if err != nil {
		return err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return err
	}
	a.ID = id
	a.CreatedAt = time.Now()
	return nil
}

const activityCols = `id, title, sku, total_stock, per_user_limit, price_cents, start_at, end_at, created_at`

func (s *MySQL) GetActivity(ctx context.Context, id int64) (*model.Activity, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+activityCols+` FROM activities WHERE id = ?`, id)
	a, err := scanActivity(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.ErrActivityNotFound
	}
	return a, err
}

func (s *MySQL) ListActivities(ctx context.Context) ([]*model.Activity, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+activityCols+` FROM activities ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Activity
	for rows.Next() {
		a, err := scanActivity(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

type scanner interface{ Scan(...interface{}) error }

func scanActivity(sc scanner) (*model.Activity, error) {
	var a model.Activity
	err := sc.Scan(&a.ID, &a.Title, &a.SKU, &a.TotalStock, &a.PerUserLimit, &a.PriceCents,
		&a.StartAt, &a.EndAt, &a.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// CreateOrder 依赖 UNIQUE(activity_id,user_id,seq) 做幂等：
// 重复消费同一条消息时 affected rows 为 0，直接当成已落库。
func (s *MySQL) CreateOrder(ctx context.Context, o *model.Order) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`INSERT IGNORE INTO orders (order_no, activity_id, user_id, seq, status, amount_cents, created_at)
		 VALUES (?,?,?,?,?,?,?)`,
		o.OrderNo, o.ActivityID, o.UserID, o.Seq, o.Status, o.AmountCents, o.CreatedAt)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n > 0 {
		return true, nil
	}
	// 没插进去有两种可能：同一条消息重复消费（幂等，正常），
	// 或者订单号撞车落到了别的单上（发号器问题，必须报错，否则这一单会凭空消失）。
	var userID, seq int64
	err = s.db.QueryRowContext(ctx,
		`SELECT user_id, seq FROM orders WHERE order_no = ?`, o.OrderNo).Scan(&userID, &seq)
	if errors.Is(err, sql.ErrNoRows) {
		// order_no 不存在，说明是 uk_user_seq 拦下的：同一用户同一 seq 已有单，
		// 这正是防超卖的最后一道物理防线在起作用。
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if userID != o.UserID || seq != o.Seq {
		return false, errs.ErrOrderNoConflict
	}
	return false, nil
}

const orderCols = `order_no, activity_id, user_id, seq, status, amount_cents, created_at, paid_at, canceled_at`

func (s *MySQL) GetOrder(ctx context.Context, orderNo string) (*model.Order, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+orderCols+` FROM orders WHERE order_no = ?`, orderNo)
	o, err := scanOrder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.ErrOrderNotFound
	}
	return o, err
}

func (s *MySQL) ListOrdersByUser(ctx context.Context, userID int64) ([]*model.Order, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+orderCols+` FROM orders WHERE user_id = ? ORDER BY created_at DESC LIMIT 200`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Order
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func scanOrder(sc scanner) (*model.Order, error) {
	var o model.Order
	var paid, canceled sql.NullTime
	err := sc.Scan(&o.OrderNo, &o.ActivityID, &o.UserID, &o.Seq, &o.Status, &o.AmountCents,
		&o.CreatedAt, &paid, &canceled)
	if err != nil {
		return nil, err
	}
	if paid.Valid {
		t := paid.Time
		o.PaidAt = &t
	}
	if canceled.Valid {
		t := canceled.Time
		o.CanceledAt = &t
	}
	o.StatusText = o.Status.String()
	return &o, nil
}

func (s *MySQL) MarkPaid(ctx context.Context, orderNo string) (bool, error) {
	return s.cas(ctx, orderNo, `UPDATE orders SET status = ?, paid_at = NOW() WHERE order_no = ? AND status = ?`, model.OrderPaid)
}

func (s *MySQL) MarkCanceled(ctx context.Context, orderNo string) (bool, error) {
	return s.cas(ctx, orderNo, `UPDATE orders SET status = ?, canceled_at = NOW() WHERE order_no = ? AND status = ?`, model.OrderCanceled)
}

func (s *MySQL) cas(ctx context.Context, orderNo, q string, to model.OrderStatus) (bool, error) {
	res, err := s.db.ExecContext(ctx, q, to, orderNo, model.OrderPending)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *MySQL) CountValidOrders(ctx context.Context, activityID int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM orders WHERE activity_id = ? AND status IN (?,?)`,
		activityID, model.OrderPending, model.OrderPaid).Scan(&n)
	return n, err
}

func (s *MySQL) AddStockLog(ctx context.Context, log *model.StockLog) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT IGNORE INTO stock_logs (activity_id, order_no, delta, reason) VALUES (?,?,?,?)`,
		log.ActivityID, log.OrderNo, log.Delta, log.Reason)
	return err
}
