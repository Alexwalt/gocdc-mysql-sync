// Package bootstrap 实现全量初始化：一致性快照 → 逻辑导出 → 导入目标库 →
// 返回快照位点，由调用方落盘并立即开始增量。
//
// 快照与位点对齐复用 mysqldump --single-transaction --master-data=2 的做法：
// FTWRL → SHOW MASTER STATUS → START TRANSACTION WITH CONSISTENT SNAPSHOT →
// UNLOCK TABLES。拿不到 RELOAD 权限或 binlog 未开启时直接失败，不退化成
// 「先取位点再开快照」的近似方案——那个窗口里的写入会两边都没有。
package bootstrap

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/alexwalt/gocdc-mysql-sync/source"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// Run 执行初始化。返回快照对应的 binlog 位点；调用方必须先持久化位点再启动增量。
func Run(ctx context.Context, srcDB, dstDB *sql.DB, schemas, includeTables []string,
	metaDB string, cfg *Config) (file string, pos int64, err error) {

	if len(schemas) == 0 {
		return "", 0, fmt.Errorf("CDC_BOOTSTRAP=1 时必须配置 CDC_SCHEMAS，拒绝导出全部库")
	}

	// 源端独立连接：FTWRL、快照事务与所有读取必须落在同一个会话上。
	srcConn, err := srcDB.Conn(ctx)
	if err != nil {
		return "", 0, fmt.Errorf("取源库连接失败：%w", err)
	}
	defer srcConn.Close()

	if _, err := srcConn.ExecContext(ctx, "SET SESSION time_zone = '"+core.TzSuffix()+"'"); err != nil {
		return "", 0, fmt.Errorf("设置源库会话时区失败：%w", err)
	}

	file, pos, err = captureSnapshot(ctx, srcConn)
	if err != nil {
		return "", 0, err
	}
	source.Log("快照位点 %s:%d", file, pos)

	tables, err := discoverTables(ctx, srcConn, schemas, includeTables, metaDB)
	if err != nil {
		return "", 0, err
	}
	if len(tables) == 0 {
		return "", 0, fmt.Errorf("订阅范围内没有可导出的表（CDC_SCHEMAS=%v CDC_TABLES=%v）",
			schemas, includeTables)
	}

	dstConn, err := dstDB.Conn(ctx)
	if err != nil {
		return "", 0, fmt.Errorf("取目标库连接失败：%w", err)
	}
	defer dstConn.Close()

	if _, err := dstConn.ExecContext(ctx, "SET SESSION time_zone = '"+core.TzSuffix()+"'"); err != nil {
		return "", 0, fmt.Errorf("设置目标库会话时区失败：%w", err)
	}
	if _, err := dstConn.ExecContext(ctx, "SET SESSION FOREIGN_KEY_CHECKS = 0"); err != nil {
		return "", 0, fmt.Errorf("关闭目标库外键检查失败：%w", err)
	}

	// 表结构与数据
	if err := loadTables(ctx, srcConn, dstConn, tables, cfg); err != nil {
		return "", 0, err
	}
	if cfg.Verify {
		if err := verifyCounts(ctx, dstConn, tables); err != nil {
			return "", 0, err
		}
	}

	if _, err := dstConn.ExecContext(ctx, "SET SESSION FOREIGN_KEY_CHECKS = 1"); err != nil {
		source.LogWarn("恢复目标库外键检查失败：%v", err)
	}
	if _, err := srcConn.ExecContext(ctx, "COMMIT"); err != nil {
		return "", 0, fmt.Errorf("结束快照事务失败：%w", err)
	}
	return file, pos, nil
}

// captureSnapshot 在专用连接上取一致性快照位点。成功后连接处于只读快照事务中，
// 后续所有读取都必须用这个连接。
func captureSnapshot(ctx context.Context, conn *sql.Conn) (string, int64, error) {
	if _, err := conn.ExecContext(ctx, "FLUSH TABLES WITH READ LOCK"); err != nil {
		return "", 0, fmt.Errorf("获取全局读锁失败（源库账号需要 RELOAD 权限）：%w", err)
	}
	locked := true
	defer func() {
		if locked {
			_, _ = conn.ExecContext(context.Background(), "UNLOCK TABLES")
		}
	}()

	file, pos, err := masterStatus(ctx, conn)
	if err != nil {
		return "", 0, err
	}
	if _, err := conn.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT"); err != nil {
		return "", 0, fmt.Errorf("开启一致性快照失败：%w", err)
	}
	if _, err := conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
		return "", 0, fmt.Errorf("释放全局读锁失败：%w", err)
	}
	locked = false
	return file, pos, nil
}

// masterStatus 读取 SHOW MASTER STATUS 的前两列（文件、位点）。列数随版本变化，
// 所以按结果集动态扫描，不写死五列。
func masterStatus(ctx context.Context, conn *sql.Conn) (string, int64, error) {
	rows, err := conn.QueryContext(ctx, "SHOW MASTER STATUS")
	if err != nil {
		return "", 0, fmt.Errorf("读取 binlog 位点失败：%w", err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return "", 0, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if !rows.Next() {
		return "", 0, fmt.Errorf("SHOW MASTER STATUS 无结果：源库未开启 binlog 或账号无 REPLICATION CLIENT 权限")
	}
	if err := rows.Scan(ptrs...); err != nil {
		return "", 0, err
	}
	file := valueString(vals[0])
	pos, ok := valueInt64(vals[1])
	if file == "" || !ok {
		return "", 0, fmt.Errorf("binlog 位点解析失败：file=%q pos=%v", file, vals[1])
	}
	return file, pos, nil
}

func valueString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(v)
	}
}

func valueInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case uint64:
		return int64(x), true
	case []byte:
		return parseInt(string(x))
	case string:
		return parseInt(x)
	default:
		return 0, false
	}
}

func parseInt(s string) (int64, bool) {
	var n int64
	if _, err := fmt.Sscan(strings.TrimSpace(s), &n); err != nil {
		return 0, false
	}
	return n, true
}
