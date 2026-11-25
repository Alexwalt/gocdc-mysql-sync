package source

// 源库查询辅助：只读元信息（information_schema、SHOW MASTER STATUS），
// 不做任何写操作——采集端对源库刻意只有读权限。

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// QuerySource 执行一条查询，返回第一行的 []any；失败返回 nil（按「取不到」
// 处理）——唯一用途是 SHOW MASTER STATUS 这类取不到就用显式配置兜底的场景。
func QuerySource(q string) []any {
	srcDBMu.Lock()
	db := srcDB
	srcDBMu.Unlock()
	if db == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil
	}
	if !rows.Next() {
		return nil
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil
	}
	return vals
}

// ShowMasterStatus 取源库当前 binlog 位点。
func ShowMasterStatus() (string, int64, error) {
	row := QuerySource("SHOW MASTER STATUS")
	if len(row) < 2 {
		return "", 0, fmt.Errorf("SHOW MASTER STATUS 无输出（源库可能没开 binlog）")
	}
	// []byte 必须转 string：Sprintf("%v") 会得到 "[109 121 ...]" 字节数组字面量。
	file := toStr(row[0])
	pos := int64(0)
	switch v := row[1].(type) {
	case int64:
		pos = v
	case uint64:
		pos = int64(v)
	case []byte:
		fmt.Sscanf(string(v), "%d", &pos)
	case string:
		fmt.Sscanf(v, "%d", &pos)
	}
	if file == "" || pos == 0 {
		return "", 0, fmt.Errorf("SHOW MASTER STATUS 输出不可解析：%v", row)
	}
	return file, pos, nil
}

var _ = sql.ErrNoRows

// toStr 把驱动返回的值转成字符串。文本协议返回值是 []byte，直接 Sprintf("%v")
// 会输出字节数组字面量，当字符串用会得到错误结果。
func toStr(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	}
	return fmt.Sprintf("%v", v)
}
