package sink

import (
	"context"
	"database/sql/driver"
	"fmt"
	"time"
)

// ClickHouseSink writes WindowResult emissions into sentinel.spc_windows (ReplacingMergeTree).
type ClickHouseSink struct {
	conn driver.Conn
}

func NewClickHouseSink(addr string) (*ClickHouseSink, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: "sentinel",
			Username: "default",
			Password: "",
		},
		Settings: clickhouse.Settings{
			// Buffer small streaming window emissions server-side to prevent ClickHouse "Too many parts" errors
			"async_insert":                 1,
			"wait_for_async_insert":        0,
			"async_insert_max_data_size":   1048576, // 1 MiB
			"async_insert_busy_timeout_ms": 200,
		},
		DialTimeout:     5 * time.Second,
		MaxOpenConns:    8,
		MaxIdleConns:    4,
		ConnMaxLifetime: 10 * time.Minute,
	})
	if err != nil {
		return nil, fmt.Errorf("sink/clickhouse: open connection: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("sink/clickhouse: ping failed at %s: %w", addr, err)
	}

	return &ClickHouseSink{conn: conn}, nil
}

func (c *ClickHouseSink) WriteWindow(ctx context.Context, res window.WindowResult) error {
	var isRetract uint8
	if res.IsRetract {
		isRetract = 1
	}

	query := `
		INSERT INTO sentinel.spc_windows (
			key, window_start, window_end, count, mean, std_dev, lcl, ucl, version, is_retract
		) VALUES (
			?, ?, ?, ?, ?, ?, ?, ?, ?, ?
		)`

	err := c.conn.Exec(
		ctx,
		query,
		res.Key,
		res.WindowStart.UTC(),
		res.WindowEnd.UTC(),
		res.Count,
		res.Mean,
		res.StdDev,
		res.LCL,
		res.UCL,
		res.Version,
		isRetract,
	)
	if err != nil {
		return fmt.Errorf("sink/clickhouse: insert window for key %s: %w", res.Key, err)
	}
	return nil
}

func (c *ClickHouseSink) Close() error {
	return c.conn.Close()
}
