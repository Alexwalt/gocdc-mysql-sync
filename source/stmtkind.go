package source

// QueryEvent 语句分类：区分 DDL / DCL / 其它。
//
// 分类原则：DDL（改表/库结构）传播执行；DCL（权限类）跳过——目标库账号体系
// 与源库无关，GRANT 可能提权或报错、CREATE USER 密码哈希语义不明；FLUSH /
// SET / KILL 等会话控制类跳过。典型 DCL：CREATE USER / GRANT / FLUSH PRIVILEGES /
// SET GLOBAL。按首关键字判断、不解析完整 SQL——binlog 语句是 MySQL 渲染的
// 规范形式，首关键字足够可靠；例外：CREATE / DROP 后跟 USER / ROLE 属 DCL，需看第二词。

import (
	"strings"
)

// StmtKind 语句类别。
type StmtKind int

const (
	// StmtOther 不需要特殊处理的语句（事务控制已在调用方过滤）。
	StmtOther StmtKind = iota
	// StmtDDL 数据定义语句，需要传播到接收端执行。
	StmtDDL
	// StmtDCL 数据控制语句（权限类），跳过不传播。
	StmtDCL
)

func (k StmtKind) String() string {
	switch k {
	case StmtDDL:
		return "DDL"
	case StmtDCL:
		return "DCL"
	default:
		return "OTHER"
	}
}

// 明确属于 DCL（权限类）的首关键字：GRANT / REVOKE 首词即定性；CREATE /
// DROP / ALTER / RENAME 后可能跟 USER/ROLE（DCL）或 TABLE/INDEX（DDL），看第二词。
var dclFirstWord = map[string]bool{
	"GRANT":  true,
	"REVOKE": true,
}

// 明确属于 DDL 的首关键字。不含 CREATE / DROP / ALTER / RENAME——
// 这几个后面可能跟 USER、ROLE 等 DCL 对象，需看第二个关键字定性。
var ddlFirstWord = map[string]bool{
	"TRUNCATE":  true,
	"COMMENT":   true, // 已废弃但老库可能有
	"OPTIMIZE":  true,
	"ANALYZE":   true,
	"REPAIR":    true,
	"RESTORE":   true,
	"IMPORT":    true,
	"DISCARD":   true, // DISCARD TABLESPACE，改变表的物理归属
	"FLASHBACK": true, // 部分云数据库支持
}

// 需要看第二个关键字才能定性的首关键字。
var ambiguousFirstWord = map[string]bool{
	"CREATE": true,
	"DROP":   true,
	"ALTER":  true,
	"RENAME": true,
}

// 紧跟 CREATE / DROP / ALTER / RENAME 时属于 DCL 的第二关键字。
var dclObjectWord = map[string]bool{
	"USER":     true,
	"ROLE":     true,
	"PROXY":    true,
	"ACCOUNT":  true,
	"PASSWORD": true,
}

// 以 DDL 首关键字开头也不传播的对象（视图/存储过程等）：范围是「仅数据定义」
// ——表、索引、库；视图/触发器/存储过程属程序逻辑，目标端可能因 DEFINER 不存在而失败。
var nonPropagatedObjectWord = map[string]bool{
	"VIEW":       true,
	"TRIGGER":    true,
	"PROCEDURE":  true,
	"FUNCTION":   true,
	"EVENT":      true,
	"DEFINER":    true, // CREATE DEFINER=`x`@`y` VIEW ...
	"SERVER":     true,
	"TABLESPACE": true,
	"LOGFILE":    true,
}

// 明确属于「跳过」的控制类首关键字。
var skipFirstWord = map[string]bool{
	"FLUSH":     true,
	"SET":       true,
	"KILL":      true,
	"RESET":     true,
	"PURGE":     true,
	"CHANGE":    true, // CHANGE MASTER / REPLICATION SOURCE
	"START":     true, // START SLAVE / REPLICA
	"STOP":      true,
	"SHUTDOWN":  true,
	"CACHE":     true, // CACHE INDEX
	"LOAD":      true, // LOAD INDEX INTO CACHE
	"INSTALL":   true,
	"UNINSTALL": true,
	"CLONE":     true,
	"XA":        true, // 两阶段提交的 XA START/END 等
	"SAVEPOINT": true,
	"RELEASE":   true,
	"LOCK":      true, // LOCK TABLES 是会话级的，不改变结构
	"UNLOCK":    true,
	"DO":        true,
	"CALL":      true,
	"HANDLER":   true,
	"USE":       true,
}

// ClassifyStatement 判断一条 QueryEvent 语句的类别。sql 是 binlog 原文
// （MySQL 已渲染成规范形式），只做首关键字判断，见文件头说明。
func ClassifyStatement(sql string) StmtKind {
	s := strings.TrimSpace(sql)
	if s == "" {
		return StmtOther
	}

	// 去掉开头的注释（binlog 里一般没有，防御性处理）
	s = stripLeadingComments(s)
	if s == "" {
		return StmtOther
	}

	w1, rest := firstWord(s)
	if w1 == "" {
		return StmtOther
	}

	// 明确跳过
	if skipFirstWord[w1] {
		return StmtOther
	}

	// 明确是 DCL（GRANT / REVOKE）
	if dclFirstWord[w1] {
		return StmtDCL
	}

	// 明确是 DDL
	if ddlFirstWord[w1] {
		return StmtDDL
	}

	// 需要看第二个词
	if ambiguousFirstWord[w1] {
		w2, _ := firstWord(rest)

		// CREATE/DROP/ALTER + USER/ROLE/... → DCL
		if w2 != "" && dclObjectWord[w2] {
			return StmtDCL
		}

		// CREATE TEMPORARY TABLE 是会话级的，不是真正的 DDL
		if w2 == "TEMPORARY" || w2 == "TEMP" {
			w3, _ := firstWord(afterWord(rest))
			if w3 == "TABLE" {
				return StmtOther
			}
		}

		// 视图/触发器/存储过程等：不传播
		if w2 != "" && nonPropagatedObjectWord[w2] {
			return StmtOther
		}

		// CREATE TABLE / ALTER TABLE / DROP TABLE / CREATE INDEX / ...
		return StmtDDL
	}

	return StmtOther
}

// firstWord 取第一个关键字（大写）与剩余部分。跳过括号等内容不处理——
// 首关键字不会出现在括号/反引号里。
func firstWord(s string) (string, string) {
	s = strings.TrimLeft(s, " \t\r\n(")
	if s == "" {
		return "", ""
	}
	i := 0
	for i < len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			i++
			continue
		}
		break
	}
	if i == 0 {
		return "", s
	}
	return strings.ToUpper(s[:i]), s[i:]
}

// afterWord 跳过剩余部分开头的一个词。
func afterWord(rest string) string {
	rest = strings.TrimLeft(rest, " \t\r\n")
	i := 0
	for i < len(rest) {
		c := rest[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			i++
			continue
		}
		break
	}
	return rest[i:]
}

// stripLeadingComments 去掉开头的 /* ... */ 与 -- 注释。
func stripLeadingComments(s string) string {
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "/*") {
			if end := strings.Index(s, "*/"); end >= 0 {
				s = s[end+2:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "--") {
			if end := strings.IndexByte(s, '\n'); end >= 0 {
				s = s[end+1:]
				continue
			}
			return ""
		}
		return s
	}
}

// DDLTarget 从 DDL 语句里尽力提取目标库名与表名，用于把 DDL 传播限制在订阅范围内的库与表
// （CDC_SCHEMAS / CDC_TABLES）。提取规则（尽力而为，binlog 语句是规范形式）：
//
//	DATABASE/SCHEMA [IF NOT EXISTS] name → schema=name, table 空
//	TABLE [IF EXISTS] [db.]table         → 限定符优先，否则 fallback
//	INDEX name ON [db.]table             → 从 ON 后取表
//	TRUNCATE [TABLE] [db.]table          → 同 TABLE
//	RENAME TABLE a TO b                  → 取 a（两端都在范围内才传播，调用方判断）
//
// 提取不到时 schema=fallbackSchema（QueryEvent.Schema 当前库）、table 空，应保守处理（不传播）。
func DDLTarget(sqlText, fallbackSchema string) (schema, table string) {
	s := stripLeadingComments(sqlText)
	w1, rest := firstWord(s)
	if w1 == "" {
		return fallbackSchema, ""
	}

	switch w1 {
	case "DATABASE", "SCHEMA":
		name := skipToIdentifier(rest)
		if name == "" {
			return fallbackSchema, ""
		}
		return name, ""

	case "CREATE", "DROP", "ALTER":
		return ddlObjectTarget(rest, fallbackSchema)

	case "INDEX":
		// CREATE [UNIQUE|FULLTEXT|SPATIAL] INDEX idx ON tbl / DROP INDEX idx ON tbl
		return indexTarget(rest, fallbackSchema)

	case "TRUNCATE":
		if w2, rest2 := firstWord(rest); w2 == "TABLE" {
			return splitQualified(skipToIdentifier(rest2), fallbackSchema)
		}
		return splitQualified(skipToIdentifier(rest), fallbackSchema)

	case "RENAME":
		if w2, rest2 := firstWord(rest); w2 == "TABLE" {
			// 取 TO 前的源表；新表名由行事件路径按订阅范围继续过滤
			up := strings.ToUpper(rest2)
			if i := strings.Index(up, " TO "); i >= 0 {
				return splitQualified(skipToIdentifier(rest2[:i]), fallbackSchema)
			}
			return splitQualified(skipToIdentifier(rest2), fallbackSchema)
		}
		return fallbackSchema, ""
	}

	return fallbackSchema, ""
}

// ddlObjectTarget 处理 CREATE / DROP / ALTER 之后的对象部分。
func ddlObjectTarget(rest, fallbackSchema string) (string, string) {
	// 反引号形式（CREATE TABLE `db`.`t`）首字符不是字母，firstWord 提取不到对象关键字，按限定名读。
	if trimmed := strings.TrimLeft(rest, " \t\r\n"); strings.HasPrefix(trimmed, "`") {
		return splitQualified(skipToIdentifier(trimmed), fallbackSchema)
	}

	w2, rest2 := firstWord(rest)
	switch w2 {
	case "DATABASE", "SCHEMA":
		name := skipToIdentifier(rest2)
		if name == "" {
			return fallbackSchema, ""
		}
		return name, ""

	case "TABLE":
		return splitQualified(skipToIdentifier(rest2), fallbackSchema)

	case "TEMPORARY":
		// CREATE TEMPORARY TABLE 会话级、已判不传播，取表名只为完整性
		if w3, rest3 := firstWord(rest2); w3 == "TABLE" {
			return splitQualified(skipToIdentifier(rest3), fallbackSchema)
		}
		return fallbackSchema, ""

	case "UNIQUE", "FULLTEXT", "SPATIAL":
		if w3, rest3 := firstWord(rest2); w3 == "INDEX" {
			return indexTarget(rest3, fallbackSchema)
		}
		return fallbackSchema, ""

	case "INDEX":
		return indexTarget(rest2, fallbackSchema)
	}

	return fallbackSchema, ""
}

// indexTarget 从 "idx_name ON tbl ..." 里取表名（ON 之后）。
func indexTarget(rest, fallbackSchema string) (string, string) {
	up := strings.ToUpper(rest)
	if i := strings.Index(up, " ON "); i >= 0 {
		return splitQualified(skipToIdentifier(rest[i+4:]), fallbackSchema)
	}
	return fallbackSchema, ""
}

// skipToIdentifier 跳过 "IF EXISTS" / "IF NOT EXISTS" / "TEMPORARY" 等
// 前导修饰词，返回第一个标识符（已去反引号，保留 db.table 限定形式）。
func skipToIdentifier(s string) string {
	s = strings.TrimLeft(s, " \t\r\n(")
	if strings.HasPrefix(s, "`") {
		return quotedQualified(s)
	}
	for {
		w, rest := firstWord(s)
		switch w {
		case "":
			return identOf(s)
		case "IF", "NOT", "EXISTS", "TEMPORARY", "TEMP":
			s = rest
			continue
		default:
			return identOf(s)
		}
	}
}

// quotedQualified 读 `a`.`b` 或 `a` 形式的完整限定名（去反引号）。
func quotedQualified(s string) string {
	var b strings.Builder
	for {
		if !strings.HasPrefix(s, "`") {
			break
		}
		i := strings.IndexByte(s[1:], '`')
		if i < 0 {
			return b.String()
		}
		b.WriteString(s[1 : 1+i])
		s = s[2+i:]
		if strings.HasPrefix(s, ".") {
			b.WriteString(".")
			s = s[1:]
			continue
		}
		break
	}
	return b.String()
}

// identOf 取开头标识符（支持反引号；点号属于限定名的一部分，对象常写成 db.table）。
func identOf(s string) string {
	s = strings.TrimLeft(s, " \t\r\n(")
	if strings.HasPrefix(s, "`") {
		if i := strings.IndexByte(s[1:], '`'); i >= 0 {
			return s[1 : 1+i]
		}
		return ""
	}
	i := 0
	for i < len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c == '.' {
			i++
			continue
		}
		break
	}
	if i == 0 {
		return ""
	}
	return s[:i]
}

// splitQualified 把 "db.table" / "table" 拆开；无限定符时 schema 用 fallback。
func splitQualified(name, fallbackSchema string) (string, string) {
	name = strings.ReplaceAll(strings.TrimSpace(name), "`", "")
	if name == "" {
		return fallbackSchema, ""
	}
	if i := strings.IndexByte(name, '.'); i > 0 {
		return name[:i], name[i+1:]
	}
	return fallbackSchema, name
}
