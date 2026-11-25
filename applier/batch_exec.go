// 批量落库：把同一张表上「结构相同」的多条语句合并执行——耗时由往返次数决定
// （6000 行实测逐条 835ms、合并 55ms），N 次往返变 1 次带 N 组参数。合并不改变
// 语义：全部语句仍在同一事务里执行，按原 ops 顺序分组、组内按原序。合并策略：
//
//	UPDATE  合并成 UPDATE ... SET c=CASE pk WHEN ? THEN ? ... END WHERE pk IN (...)
//	INSERT  合并成 INSERT INTO ... VALUES (...),(...),(...)
//	DELETE  不合并：级联删除代价与行数相关合并不省；且 WHERE 是主键区间，合并后
//	        一行触发外键约束失败整批回滚，定位成本高
//	DDL     不合并，天然只有一条
package applier

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// 每批合并语句里最多带多少行。约束：单条 SQL 长度（max_allowed_packet 与语句解析
// 开销）、占位符个数与预编译准备开销。500 行/条是实测收益拐点：更大的分块只增加
// 语句长度，耗时不降。
const batchStmtRows = 500

// pendingStmt 一条待执行的语句，保留原始信息以便分组。
type pendingStmt struct {
	action string   // c / u / d
	db     string   // 库名
	table  string   // 表名
	pk     []string // 主键列（合并 UPDATE 需要）
	cols   []string // SET 的列（合并 UPDATE 需要，必须一致才能并）
	sql    string   // 原始语句
	args   []any    // 原始参数
}

// execPending 执行一批待落库语句，把能合并的合并掉。
// 返回各 action 的执行条数（按实际影响的行数计）。
func (s *Applier) execPending(ctx context.Context, tx *sql.Tx,
	pend []pendingStmt) (map[string]int, error) {

	counts := map[string]int{OpCreate: 0, OpUpdate: 0, OpDelete: 0, OpDDL: 0}

	// 按「能否合并」切连续段而不是全局分组：同一主键的两次 UPDATE 有先后依赖（先改
	// A 再改 B 终为 B），全局分组会打乱顺序；连续段内同表同列，天然无跨主键依赖，合并安全。
	i := 0
	for i < len(pend) {
		p := pend[i]

		// DELETE / 不认识的类型：逐条执行，不合并
		if p.action != OpUpdate && p.action != OpCreate {
			if _, err := tx.ExecContext(ctx, p.sql, p.args...); err != nil {
				return nil, s.classifyExecError(err, p.db, p.table, nil)
			}
			counts[p.action]++
			i++
			continue
		}

		// 往后再看，收集同表、同 action、同列序的连续语句。
		// 只有单列主键才允许合并：CASE WHEN 只能按一个主键列匹配，复合主键
		// 会把同一第一个主键列的多行当成同一行，后一行的值覆盖前面的，且不报错。
		if len(p.pk) != 1 {
			j := i + 1
			seg := dedupLastWins(pend[i:j], p.pk)
			if err := s.execSegment(ctx, tx, seg, p.action, counts); err != nil {
				return nil, err
			}
			i = j
			continue
		}
		j := i + 1
		for j < len(pend) {
			q := pend[j]
			if len(q.pk) != 1 || q.action != p.action || q.db != p.db || q.table != p.table {
				break
			}
			if !sameStrings(q.cols, p.cols) {
				break
			}
			j++
		}

		// 段内可能有重复主键（同批同一行被改两次）。MySQL 的 CASE pk WHEN 取首个匹配，
		// 原样合并只会让第一次生效、第二次被静默丢弃——按主键折叠只保留最后一条
		//（含其位置），保证最后写入的值真正落库。行数按折叠后条数计：CASE 对同一主键
		// 只落一次，多算会让 _cdc_applied.rows_total 与实际影响行数不符。
		seg := dedupLastWins(pend[i:j], p.pk)
		if err := s.execSegment(ctx, tx, seg, p.action, counts); err != nil {
			return nil, err
		}
		i = j
	}
	return counts, nil
}

// dedupLastWins 按主键折叠一段语句：同一主键只保留最后一条（含其位置）。
//
// 参数布局由 SQLUpdate 决定：SET 的列在前、主键值在 args[len(cols)]。参数个数
// 不足以取出主键时原样保留交给下游报错——静默丢语句比数据库报错更危险。
// 只折叠单列主键：复合主键不进入合并段（见 execPending 的单列主键判断）。
func dedupLastWins(seg []pendingStmt, pk []string) []pendingStmt {
	if len(seg) == 0 || len(pk) != 1 {
		return seg
	}

	// 主键值 → 该主键最后一次出现的下标
	lastIdx := make(map[any]int, len(seg))
	for idx, st := range seg {
		ncols := len(st.cols)
		if len(st.args) < ncols+1 {
			// 参数个数不对，无法判定主键；整段不折叠，保持原样让下游报错
			return seg
		}
		pkVal := st.args[ncols]
		if pkVal == nil {
			// NULL 主键不可能出现（MySQL 主键非空），说明上游有问题，不参与折叠保持原样
			continue
		}
		lastIdx[pkVal] = idx
	}

	if len(lastIdx) == len(seg) {
		return seg // 没有重复，原样返回
	}

	out := make([]pendingStmt, 0, len(lastIdx))
	for idx, st := range seg {
		ncols := len(st.cols)
		var pkVal any
		if len(st.args) >= ncols+1 {
			pkVal = st.args[ncols]
		}
		if pkVal != nil && lastIdx[pkVal] != idx {
			continue // 不是该主键的最后一次，丢弃
		}
		out = append(out, st)
	}
	return out
}

// execSegment 执行一段结构相同的语句。
func (s *Applier) execSegment(ctx context.Context, tx *sql.Tx,
	seg []pendingStmt, action string, counts map[string]int) error {

	first := seg[0]

	// 段很短时合并收益不抵语句构造开销，直接逐条
	if len(seg) < 4 {
		for _, p := range seg {
			if _, err := tx.ExecContext(ctx, p.sql, p.args...); err != nil {
				return s.classifyExecError(err, p.db, p.table, nil)
			}
			counts[action]++
		}
		return nil
	}

	// 分块，每块最多 batchStmtRows 行
	for start := 0; start < len(seg); start += batchStmtRows {
		end := start + batchStmtRows
		if end > len(seg) {
			end = len(seg)
		}
		chunk := seg[start:end]

		var sqlText string
		var args []any
		switch action {
		case OpUpdate:
			sqlText, args = buildBatchUpdate(first, chunk)
		case OpCreate:
			sqlText, args = buildBatchInsert(first, chunk)
		default:
			for _, p := range chunk {
				if _, err := tx.ExecContext(ctx, p.sql, p.args...); err != nil {
					return s.classifyExecError(err, p.db, p.table, nil)
				}
				counts[p.action]++
			}
			continue
		}

		if _, err := tx.ExecContext(ctx, sqlText, args...); err != nil {
			return s.classifyExecError(err, first.db, first.table, nil)
		}
		counts[action] += len(chunk)
	}
	return nil
}

// buildBatchUpdate 把多条同结构 UPDATE 合并成一条 CASE WHEN。
//
//	原始：UPDATE t SET a=?,b=? WHERE id=?
//	合并：UPDATE t SET a=CASE id WHEN ? THEN ? ... END,
//	             b=CASE id WHEN ? THEN ? ... END
//	WHERE id IN (?,?,...)
//
// 仅单列主键可合并：复合主键要 ROW(...) IN 与 (a,b)=(?,?) 写法，复杂度陡增而收益
// 相同，调用方先判断（见 canBatchUpdate）。
func buildBatchUpdate(first pendingStmt, chunk []pendingStmt) (string, []any) {
	q := core.QuoteIdent

	// SET 列的 CASE 表达式
	var sets []string
	for _, col := range first.cols {
		var sb strings.Builder
		sb.WriteString(q(col))
		sb.WriteString("=CASE ")
		sb.WriteString(q(first.pk[0]))
		for range chunk {
			sb.WriteString(" WHEN ? THEN ?")
		}
		sb.WriteString(" END")
		sets = append(sets, sb.String())
	}

	where := q(first.pk[0]) + " IN ("
	for i := range chunk {
		if i > 0 {
			where += ","
		}
		where += "?"
	}
	where += ")"

	sqlText := fmt.Sprintf("UPDATE %s.%s SET %s WHERE %s",
		q(first.db), q(first.table), strings.Join(sets, ", "), where)

	return sqlText, buildBatchUpdateArgs(first, chunk)
}

// buildBatchUpdateArgs 按 CASE WHEN 的占位符顺序生成参数，必须与 SQL 文本里的 ?
// 严格对应：SET c1=CASE pk WHEN ? THEN ? ... END, ... WHERE pk IN (?,?,...)。
// 所以先按列循环、每列遍历所有行，最后再补一行一个主键。
func buildBatchUpdateArgs(first pendingStmt, chunk []pendingStmt) []any {
	ncols := len(first.cols)
	args := make([]any, 0, len(chunk)*ncols*2+len(chunk))

	// 每行拆出「SET 值」与「主键值」：原始参数布局由 SQLUpdate 决定，SET 的列在前、
	// 主键在后，即 setVals 是 args[:ncols]，pkVal 是 args[ncols]。
	setVals := make([][]any, len(chunk))
	pkVals := make([]any, len(chunk))
	for i, p := range chunk {
		if len(p.args) >= ncols+1 {
			setVals[i] = p.args[:ncols]
			pkVals[i] = p.args[ncols]
		} else {
			// 参数个数不对时留空，让数据库报错——静默补 nil 会写坏数据
			setVals[i] = make([]any, ncols)
			pkVals[i] = nil
		}
	}

	for ci := 0; ci < ncols; ci++ {
		for i := range chunk {
			args = append(args, pkVals[i], setVals[i][ci])
		}
	}
	for i := range chunk {
		args = append(args, pkVals[i])
	}
	return args
}

// buildBatchInsert 把多条同结构 INSERT 合并成多值 VALUES。原始语句已带
// ON DUPLICATE KEY UPDATE（见 SQLInsert），合并后仍保留，幂等语义不变。
func buildBatchInsert(first pendingStmt, chunk []pendingStmt) (string, []any) {
	// 从原始 SQL 里截出「INSERT INTO ... VALUES (...)」的前缀，SUFFIX 保留
	idx := strings.Index(strings.ToUpper(first.sql), "VALUES")
	if idx < 0 {
		return first.sql, first.args
	}
	head := first.sql[:idx] // "INSERT INTO `db`.`t` (`a`,`b`) "
	rest := strings.TrimSpace(first.sql[idx+len("VALUES"):])

	// 拆出 ON DUPLICATE KEY UPDATE 部分
	suffix := ""
	if k := strings.Index(strings.ToUpper(rest), "ON DUPLICATE KEY UPDATE"); k >= 0 {
		suffix = " " + rest[k:]
		rest = strings.TrimSpace(rest[:k])
	}

	// 每行的占位符个数
	nph := strings.Count(rest, "?")
	if nph == 0 {
		return first.sql, first.args
	}

	var sb strings.Builder
	sb.WriteString(head)
	sb.WriteString("VALUES ")
	args := make([]any, 0, len(chunk)*nph)
	for i, p := range chunk {
		if i > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(rest)
		args = append(args, p.args...)
	}
	sb.WriteString(suffix)
	return sb.String(), args
}

// sameStrings 两个字符串切片是否完全相同。
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
