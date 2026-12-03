CREATE DATABASE IF NOT EXISTS seckill DEFAULT CHARACTER SET utf8mb4;
USE seckill;

CREATE TABLE IF NOT EXISTS activities (
  id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  title          VARCHAR(128)    NOT NULL,
  sku            VARCHAR(64)     NOT NULL,
  total_stock    BIGINT          NOT NULL,
  per_user_limit BIGINT          NOT NULL DEFAULT 1,
  price_cents    BIGINT          NOT NULL DEFAULT 0,
  start_at       DATETIME        NOT NULL,
  end_at         DATETIME        NOT NULL,
  created_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_window (start_at, end_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- uk_user_seq 是防超卖的最后一道物理防线：
-- 限购 N 件时，同一用户在同一活动内最多只可能存在 N 行（seq = 1..N）。
CREATE TABLE IF NOT EXISTS orders (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_no     VARCHAR(32)     NOT NULL,
  activity_id  BIGINT UNSIGNED NOT NULL,
  user_id      BIGINT UNSIGNED NOT NULL,
  seq          BIGINT          NOT NULL,
  status       TINYINT         NOT NULL COMMENT '1待支付 2已支付 3已取消',
  amount_cents BIGINT          NOT NULL DEFAULT 0,
  created_at   DATETIME        NOT NULL,
  paid_at      DATETIME        NULL,
  canceled_at  DATETIME        NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_order_no (order_no),
  UNIQUE KEY uk_user_seq (activity_id, user_id, seq),
  KEY idx_user (user_id, created_at),
  KEY idx_activity_status (activity_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS stock_logs (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  activity_id BIGINT UNSIGNED NOT NULL,
  order_no    VARCHAR(32)     NOT NULL,
  delta       INT             NOT NULL COMMENT '-1 扣减 / +1 回补',
  reason      VARCHAR(32)     NOT NULL,
  created_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_order_reason (order_no, reason),
  KEY idx_activity (activity_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
