package core

// 大事务切分与对账 SQL 生成。对账函数被采集端/接收端/对账工具三处共用，
// 必须生成逐字一致的 SQL——SQL 不同指纹不可比；改任何分支必须三端一起改、
// 一起部署，否则对账报成片假差异。

import (
	"fmt"
	"strings"
)

// OpSize 单条变更记录序列化后的字节数，用于估算分片大小。
func OpSize(op any) int {
	b, err := MarshalCanonical(op)
	if err != nil {
		return 0
	}
	return len(b)
}

// SplitOps 按顺序把 ops 切成若干片，每片 JSON 字节数尽量不超过 partLimit。
// 这是「传输层分片」不是「事务拆分」：每片仍属同一 binlog 事务，接收端
// 收齐后在同一数据库事务里提交，原子性不受影响。规则：顺序不变不重排；
// 单片可略超（单条自身超限时独占一片）；输入为空返回 [][]any{{}} 保证至少一片。
func SplitOps(ops []any, partLimit int) [][]any {
	if partLimit < 1 {
		partLimit = 1
	}
	var parts [][]any
	var cur []any
	curLen := 0
	for _, op := range ops {
		n := OpSize(op)
		// 当前片已有内容且再加就超限 → 先封片
		if len(cur) > 0 && curLen+n > partLimit {
			parts = append(parts, cur)
			cur = nil
			curLen = 0
		}
		cur = append(cur, op)
		curLen += n
	}
	if len(cur) > 0 {
		parts = append(parts, cur)
	}
	if len(parts) == 0 {
		return [][]any{{}}
	}
	return parts
}

// IsLargeTxn 判断事务是否按大事务处理：行数或字节数任一达标即真——只按
// 行数不够，一行带 TEXT 的记录可能是纯整数行的几十倍。边界用 >=：阈值本身
// 算命中，写成 > 配置值与生效值差一。判定结果只影响分几片，不影响事务边界。
func IsLargeTxn(rows, plainBytes, limitRows, limitBytes int) bool {
	return rows >= limitRows || plainBytes >= limitBytes
}

// --- 对账：列表达式与桶 SQL ---

// binaryTypes 按二进制处理的列类型：转十六进制，避免字符集转换带来的字节差异
var binaryTypes = map[string]bool{
	"binary": true, "varbinary": true, "tinyblob": true, "blob": true,
	"mediumblob": true, "longblob": true, "bit": true, "geometry": true,
	"point": true, "linestring": true, "polygon": true,
	"multipoint": true, "multilinestring": true, "multipolygon": true,
	"geometrycollection": true,
}

// timeTypes 需要固定格式化的时间类型：直接 CAST 成 CHAR 会因客户端会话时区不同而不同
var timeTypes = map[string]bool{"datetime": true, "timestamp": true}

// floatTypes 需要先无损扩成 DOUBLE 再转字符的浮点类型。FLOAT CAST 成 CHAR
// 只有 6 位有效数字：16777216 与 16777232 两个不同存储值都出 "16777200"，
// 第七位有效数字的差异永远查不出来。先 CAST 成 DOUBLE 得 17 位往返表示；
// DOUBLE 套这层是幂等的，但两端列类型一个 FLOAT 一个 DOUBLE 时只有套了才暴露差异。
var floatTypes = map[string]bool{"float": true, "double": true}

// QuoteIdent 反引号包裹标识符。名字里本身有反引号时按 MySQL 规则写两次。
func QuoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// ColExpr 为单列生成参与指纹计算的 SQL 表达式，四条分支对应四类易错数据：
//  1. 二进制列——必须 HEX：CAST 成 CHAR 按连接字符集转换，非法字节替换结果两端可能不同。
//  2. DATETIME / TIMESTAMP——必须显式 DATE_FORMAT：CAST 成 CHAR 依赖会话 time_zone，两端不一致差 8 小时。
//  3. FLOAT / DOUBLE——先 CAST 成 DOUBLE 再转字符，见 floatTypes。
//  4. 其余（DECIMAL、整型、字符串、JSON）——CAST 成 CHAR。
//
// 最后统一套 IFNULL(..., CHAR(0))：CONCAT_WS 跳过 NULL 参数，('a',NULL,'c') 与
// ('a','c',NULL) 会拼出同一串；CHAR(0)（NUL 字节）是不可能混淆的占位符。
// DATE_FORMAT 格式串用单百分号（SQL 的 ? 占位符由驱动处理、不做 % 替换）；双百分号会让格式串失效却不报错。
func ColExpr(col, dataType string) string {
	t := strings.ToLower(strings.TrimSpace(dataType))
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = strings.TrimSpace(t[:i])
	}
	c := QuoteIdent(col)

	var inner string
	switch {
	case binaryTypes[t]:
		inner = "HEX(" + c + ")"
	case timeTypes[t]:
		// 单百分号：Go 端不走 % 参数替换
		inner = "DATE_FORMAT(" + c + ", '%Y-%m-%d %H:%i:%s.%f')"
	case floatTypes[t]:
		inner = "CAST(CAST(" + c + " AS DOUBLE) AS CHAR)"
	default:
		inner = "CAST(" + c + " AS CHAR)"
	}
	return "IFNULL(" + inner + ", CHAR(0))"
}

// Column 列名与类型。
type Column struct {
	Name string
	Type string
}

// ConcatExpr 把列清单拼成一个 CONCAT_WS 表达式。columns 顺序必须两端一致——
// 调用方都从 information_schema 按 ORDINAL_POSITION 取，不要中途重排。
func ConcatExpr(columns []Column) string {
	if len(columns) == 0 {
		// 没有任何列时给一个常量，保证 CONCAT_WS 至少有一个参数
		return "'-'"
	}
	parts := make([]string, len(columns))
	for i, c := range columns {
		parts[i] = ColExpr(c.Name, c.Type)
	}
	return "CONCAT_WS('|', " + strings.Join(parts, ", ") + ")"
}

// BucketSQL 生成主键区间内的指纹聚合 SQL，产出三列：n（行数）、h（XOR 指纹）、
// s（SUM 指纹）。BIT_XOR(CRC32(...)) 与行序无关，两端不需扫描顺序一致；
// SUM(CRC32(...)) 作第二校验值，两个 32 位值同时碰撞概率可忽略。不用
// GROUP_CONCAT（依赖行序，分片表两端顺序必然不同）、不用 CHECKSUM TABLE
// （PolarDB-X 分片表不支持，且算的是物理页）。占位符用 ?（database/sql
// 风格），由驱动负责转义。
func BucketSQL(db, table string, columns []Column, pk string, withPKFilter bool) string {
	e := ConcatExpr(columns)
	sql := "SELECT COUNT(*) AS n, " +
		"IFNULL(BIT_XOR(CRC32(" + e + ")), 0) AS h, " +
		"IFNULL(SUM(CRC32(" + e + ")), 0) AS s " +
		"FROM " + QuoteIdent(db) + "." + QuoteIdent(table)
	if withPKFilter {
		q := QuoteIdent(pk)
		sql += " WHERE " + q + " > ? AND " + q + " <= ?"
	}
	return sql
}

// RowSQL 生成「逐行指纹」查询用于差异桶下钻：返回主键 + 该行 CRC32。主键
// CAST 成 CHAR 返回统一成字符串，两端好比（BIGINT UNSIGNED 驱动会转成
// Decimal 或 str）。四个占位符依次是：区间下界、区间上界、游标（上一页最后
// 一行主键）、每页行数。分页用游标不用 OFFSET：OFFSET 越翻越慢（引擎要先
// 定位并丢弃前 N 行，总扫描量平方级），游标每页从索引精确位置起扫、单页恒定。
// 三个 id 条件缺一不可：lo 定桶下界、hi 定桶上界、cursor 游标，优化器会合并
// 成 (max(lo,cursor), hi]。必须 ORDER BY id，否则 LIMIT 取到任意行，游标推进失去意义。
func RowSQL(db, table string, columns []Column, pk string) string {
	e := ConcatExpr(columns)
	q := QuoteIdent(pk)
	return "SELECT CAST(" + q + " AS CHAR) AS pk, CRC32(" + e + ") AS h " +
		"FROM " + QuoteIdent(db) + "." + QuoteIdent(table) +
		" WHERE " + q + " > ? AND " + q + " <= ? AND " + q + " > ?" +
		" ORDER BY " + q + " LIMIT ?"
}

// Bucket 一个主键区间，语义是 Lo < pk <= Hi。
type Bucket struct {
	Lo int64
	Hi int64
}

// BucketRanges 把整数主键区间 [minPK, maxPK] 切成等宽左开右闭桶，首桶 lo 取
// minPK-1 保证最小值落进第一桶。用等宽区间不用 MOD(pk, N)：PolarDB-X 上
// 区间条件能下推到各 DN，MOD 不能、会退化全表扫描。主键稀疏会有空桶（n=0）
// 不影响正确性；maxBuckets 是保险丝，超了按倍数放大 step，避免大表算出几百万个桶。
func BucketRanges(minPK, maxPK, step int64, maxBuckets int) ([]Bucket, error) {
	if step < 1 {
		return nil, fmt.Errorf("step 必须 >= 1")
	}
	if maxPK < minPK {
		return nil, nil
	}
	span := maxPK - minPK + 1
	if span <= 0 {
		// int64 溢出保护：minPK 是负数且 maxPK 很大时 span 会溢出
		return nil, nil
	}
	need := (span + step - 1) / step
	for need > int64(maxBuckets) {
		step *= 2
		need = (span + step - 1) / step
	}
	var out []Bucket
	lo := minPK - 1
	for lo < maxPK {
		hi := lo + step
		if hi > maxPK || hi < lo { // 溢出保护
			hi = maxPK
		}
		out = append(out, Bucket{Lo: lo, Hi: hi})
		lo = hi
	}
	return out, nil
}

// --- 位点比较 ---

// PosAdvance 判断新位点是否更靠后，返回应采用的值。位点只前进不后退：迟到
// 的重放分片不能把位点改小，否则重启后从更早位置重放。文件名按字符串比较
// 即可：mysql-bin.000001 这类零填充格式字典序等于数值序；即使前缀不同，
// 字典序仍给出确定结果，不会来回跳。
func PosAdvance(curFile string, curPos int64, newFile string, newPos int64) (string, int64, bool) {
	if newFile == "" {
		return curFile, curPos, false
	}
	if curFile == "" {
		return newFile, newPos, true
	}
	if newFile > curFile {
		return newFile, newPos, true
	}
	if newFile < curFile {
		return curFile, curPos, false
	}
	if newPos > curPos {
		return newFile, newPos, true
	}
	return curFile, curPos, false
}
