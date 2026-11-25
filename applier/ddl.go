package applier

// DDL 执行：把源库的表结构变更自动同步到目标库，所有 DDL 都传播，只有 DCL
//（GRANT / CREATE USER 等权限语句）不传播。
//
// 必须在事务外执行：MySQL 的 DDL 会隐式提交当前事务，在 tx 里执行 ALTER TABLE
// 会让事务先被提交掉、后续 Commit 变空操作，且 DDL 失败时前面的数据变更也已提交
// 回滚不回来。所以 ApplyBatch 里的顺序是：提交已攒数据 → 独立连接执行 DDL → 记录。
//
// 幂等：重放（tap 重启、网络重试）会让同一条 DDL 到达多次，对「已存在」类错误
// 容错，避免重放时整条链路卡死：
//	1050 表已存在 / 1061 索引已存在 / 1060 列已存在
//	1091 要删的索引或列不存在 / 1007 库已存在 / 1008 要删的库不存在
//	→ 均视为成功；其余错误（权限、语法、外键依赖）一律上抛，让链路停下等人工。

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// execDDL 在独立连接上执行一条 DDL。
//
// 不带事务：DDL 会隐式提交，包在事务里既无效又掩盖失败。
//
// binlog 里的 DDL 语句不带库名（binlog 记录的是 USE xxx 之后的裸语句），直接执行
// 会报 Error 1046 No database selected，所以执行前先切到对应库；库名由采集端从
// QueryEvent.Schema 带来，为空（老版本采集端）时跳过 USE、靠语句自带的库名前缀，
// 那种情况下执行失败会上抛，不会静默跳过。
func (s *Applier) execDDL(ctx context.Context, schema, sqlText string) error {
	stmts := splitDDLStatements(sqlText)
	if len(stmts) == 0 {
		return nil
	}

	// 用独立连接执行，保证 USE 与 DDL 在同一条连接上
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("取连接失败：%w", err)
	}
	defer conn.Close()

	if schema != "" {
		// 库名要引号包裹，防止含特殊字符
		if _, err := conn.ExecContext(ctx, "USE "+core.QuoteIdent(schema)); err != nil {
			return fmt.Errorf("切库到 %s 失败：%w", schema, err)
		}
	}

	for _, st := range stmts {
		if _, err := conn.ExecContext(ctx, st); err != nil {
			if isBenignDDLError(err, st) {
				Log("DDL 已是目标状态，跳过：%s", clipSQLText(st, 160))
				continue
			}
			return err
		}
		Log("已执行 DDL（库 %s）：%s", schema, clipSQLText(st, 160))
	}
	return nil
}

// splitDDLStatements 按分号拆分多条 DDL。binlog 里一条 QueryEvent 通常只有一条
// 语句，但 mysqlbinlog 形式或某些客户端会产生多语句；拆时跳过引号与反引号内部的分号。
func splitDDLStatements(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}

	var (
		out []string
		cur strings.Builder
		// 当前所处的引号：0 无，'\'' 单引号，'"' 双引号，'`' 反引号
		quote byte
	)
	for i := 0; i < len(s); i++ {
		c := s[i]

		// 处理转义（引号内的 \\' 之类）
		if c == '\\' && quote != 0 && i+1 < len(s) {
			cur.WriteByte(c)
			cur.WriteByte(s[i+1])
			i++
			continue
		}

		if quote != 0 {
			if c == quote {
				quote = 0
			}
			cur.WriteByte(c)
			continue
		}

		switch c {
		case '\'', '"', '`':
			quote = c
			cur.WriteByte(c)
		case ';':
			if st := strings.TrimSpace(cur.String()); st != "" {
				out = append(out, st)
			}
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	if st := strings.TrimSpace(cur.String()); st != "" {
		out = append(out, st)
	}
	return out
}

// isBenignDDLError 判断「目标已经是期望状态」这类可忽略的错误。
// 以错误码为主（码稳定，文本随版本与语言变化）；1091 兼指「索引/列不存在」，
// 都是「要删的东西本来就没有」，可忽略。
func isBenignDDLError(err error, sqlText string) bool {
	me, ok := err.(*mysql.MySQLError)
	if !ok {
		return false
	}
	switch me.Number {
	case 1050, // Table already exists
		1007, // Database already exists
		1061, // Duplicate key name（索引已存在）
		1060, // Duplicate column name
		1091: // 要删的索引/列不存在
		return true
	}
	return false
}

// ddlSchemaAllowed 判断 DDL 的目标库是否在 CDC_SCHEMAS 白名单内。
//
// 白名单未配置时放行，与数据路径语义一致（留空 = 不限制）。schema 为空时视为拒绝：
// DDL 报文不带库名时无法确认作用范围，明确拒绝比静默执行安全——与采集端「提取不到
// 目标库就保守不传播」是同一个取舍。
func ddlSchemaAllowed(schemas map[string]bool, schema string) bool {
	if len(schemas) == 0 {
		return true
	}
	if schema == "" {
		return false
	}
	return schemas[schema]
}

// clipSQLText 截断 SQL 便于日志与告警展示。
func clipSQLText(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.TrimSpace(s)
	if n <= 0 || len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// IsDDLInBatch 批次里是否含 DDL。DDL 批次不能与其他批次并行（否则可能先落到旧
// 结构上），上层据此决定并发分组策略。
func IsDDLInBatch(ops []Op) bool {
	for _, o := range ops {
		if strOf(o["op"]) == OpDDL {
			return true
		}
	}
	return false
}
