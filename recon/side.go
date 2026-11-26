// Package recon 是对账工具：比对一个库表在源端与目标端的数据是否一致。
//
// 不能直接比全表校验和：CHECKSUM TABLE 受表空间物理布局影响，两端数据一致也可能
// 算出不同值；GROUP_CONCAT 依赖行序，分片表两端顺序必然不同。所以按主键等宽分桶、
// 每桶算 XOR 与 SUM 指纹、桶级比对、差异桶逐行下钻。两端都直连 MySQL，
// 用同一个 Side 实现，保证两侧算法与 SQL 完全一致。
package recon

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// Side 对账的一侧。两端都实现这个接口。
type Side interface {
	Label() string
	Close()
	// TableMeta 返回列清单（按序号）与主键列。
	TableMeta(db, table string) ([]core.Column, []string, error)
	// Schema 返回完整列定义（含长度精度），供两端比对。
	Schema(db, table string) ([]ColumnDef, error)
	// MinMaxPK 返回主键最小值、最大值、总行数。
	MinMaxPK(db, table, pk string) (*int64, *int64, int64, error)
	// Fingerprint 按桶算指纹。
	Fingerprint(db, table, pk string, buckets []core.Bucket) ([]BucketFP, error)
	// Rows 取一个桶内全部行的 (主键 → CRC32)。
	Rows(db, table, pk string, lo, hi int64, limit int) (map[string]int64, error)
	// ListTables 列出某库中可对账的表（单列整数主键），供 `--tables 库.*`
	// 通配符展开。对账器两端都直连，展开时查目标端——以目标端实际存在的表为准。
	ListTables(db string) ([]TableInfo, error)
}

// TableInfo 一张可对账表的基本信息。
type TableInfo struct {
	Table  string `json:"table"`
	PK     string `json:"pk"`
	PKType string `json:"pk_type"`
	// Rows 估算行数。InnoDB 的这个值是估算，只用于排序和展示。
	Rows int64 `json:"rows"`
}

// ColumnDef 完整列定义。
type ColumnDef struct {
	Name       string `json:"name"`
	DataType   string `json:"data_type"`
	ColumnType string `json:"column_type"`
}

// BucketFP 一个桶的指纹。
type BucketFP struct {
	Lo int64 `json:"lo"`
	Hi int64 `json:"hi"`
	N  int64 `json:"n"`
	H  int64 `json:"h"`
	S  int64 `json:"s"`
}

// ---- 直连一侧 ----

// DbSide 直连 MySQL 的一侧。
type DbSide struct {
	label      string
	db         *sql.DB
	tzFixed    bool
	ctx        context.Context
	queryDelay time.Duration
}

// NewDbSide 建连。必须把会话时区固定住：TIMESTAMP 读取受 time_zone 影响，
// 两端不一致会差 8 小时、表现为整表假差异。连接池下 SET SESSION 不被新连接继承，
// 所以时区要同时走 DSN 的 loc 参数（驱动侧解析）与 time_zone 参数（服务端渲染）。
func NewDbSide(host string, port int, user, password, charset, label string, verifyTLS ...bool) (*DbSide, error) {
	mc := mysql.NewConfig()
	mc.User = user
	mc.Passwd = password
	mc.Net = "tcp"
	if len(verifyTLS) > 0 && verifyTLS[0] {
		mc.TLSConfig = "true"
	}
	mc.Addr = net.JoinHostPort(host, strconv.Itoa(port))
	mc.ParseTime = false
	mc.Loc = time.Local
	mc.Params = map[string]string{
		"charset":   charset,
		"time_zone": "'" + core.TzSuffix() + "'",
	}

	db, err := sql.Open("mysql", mc.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("%s 侧打开失败：%w", label, err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("%s 侧连不上：%w", label, err)
	}
	return &DbSide{label: label, db: db, tzFixed: true}, nil
}

// WithContext returns a request-scoped view of the same database connection pool.
func (s *DbSide) WithContext(ctx context.Context, delay time.Duration) *DbSide {
	copy := *s
	copy.ctx = ctx
	copy.queryDelay = delay
	return &copy
}

func (s *DbSide) queryContext() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *DbSide) waitForQuery() error {
	if s.queryDelay <= 0 {
		return nil
	}
	t := time.NewTimer(s.queryDelay)
	defer t.Stop()
	ctx := s.queryContext()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Label 侧名。
func (s *DbSide) Label() string { return s.label }

// Close 关闭。
func (s *DbSide) Close() {
	if s.db != nil {
		s.db.Close()
	}
}

// ListTables 列出某库中「单列整数主键」的表（供通配符展开）。
// 与 sink 侧的实现口径必须一致：两处逻辑重复是刻意的，否则同一个 `库.*`
// 在直连/接口两种模式下会展开出不同的表。
func (s *DbSide) ListTables(db string) ([]TableInfo, error) {
	const q = "SELECT TABLE_NAME, COLUMN_NAME, SEQ_IN_INDEX " +
		"FROM information_schema.STATISTICS " +
		"WHERE TABLE_SCHEMA=? AND INDEX_NAME='PRIMARY' " +
		"ORDER BY TABLE_NAME, SEQ_IN_INDEX"

	rows, err := s.db.QueryContext(s.queryContext(), q, db)
	if err != nil {
		return nil, fmt.Errorf("查主键信息失败：%w", err)
	}
	defer rows.Close()

	pkOf := map[string]string{}
	multiPK := map[string]bool{}
	for rows.Next() {
		var table, col string
		var seq int
		if err := rows.Scan(&table, &col, &seq); err != nil {
			return nil, err
		}
		if seq == 1 {
			pkOf[table] = col
		} else {
			multiPK[table] = true
			delete(pkOf, table)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for t := range multiPK {
		delete(pkOf, t)
	}
	if len(pkOf) == 0 {
		return nil, nil
	}

	// 查主键列类型，过滤掉非整数的
	names := make([]string, 0, len(pkOf))
	for t := range pkOf {
		names = append(names, t)
	}
	sort.Strings(names)

	var out []TableInfo
	for _, t := range names {
		var dataType string
		err := s.db.QueryRowContext(s.queryContext(),
			"SELECT DATA_TYPE FROM information_schema.COLUMNS "+
				"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?",
			db, t, pkOf[t]).Scan(&dataType)
		if err != nil {
			continue
		}
		if !isIntType(dataType) {
			continue
		}
		var rowCount int64
		_ = s.db.QueryRowContext(s.queryContext(),
			"SELECT IFNULL(TABLE_ROWS,0) FROM information_schema.TABLES "+
				"WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", db, t).Scan(&rowCount)
		out = append(out, TableInfo{
			Table: t, PK: pkOf[t], PKType: strings.ToLower(dataType), Rows: rowCount,
		})
	}
	return out, nil
}

// isIntType 判断是否整数类型（对账分桶只支持整数主键）。
func isIntType(t string) bool {
	switch strings.ToLower(t) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		return true
	}
	return false
}

// TableMeta 取列清单与主键。列顺序按 ORDINAL_POSITION，两端必须一致。
func (s *DbSide) TableMeta(db, table string) ([]core.Column, []string, error) {
	ctx := s.queryContext()
	rows, err := s.db.QueryContext(ctx,
		"SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
		db, table)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var cols []core.Column
	for rows.Next() {
		var name, dtype string
		if err := rows.Scan(&name, &dtype); err != nil {
			return nil, nil, err
		}
		cols = append(cols, core.Column{Name: name, Type: dtype})
	}
	if len(cols) == 0 {
		return nil, nil, fmt.Errorf("%s 侧不存在表 %s.%s", s.label, db, table)
	}

	pkRows, err := s.db.QueryContext(ctx,
		"SELECT COLUMN_NAME FROM information_schema.STATISTICS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' "+
			"ORDER BY SEQ_IN_INDEX", db, table)
	if err != nil {
		return cols, nil, nil
	}
	defer pkRows.Close()
	var pkCols []string
	for pkRows.Next() {
		var c string
		if pkRows.Scan(&c) == nil {
			pkCols = append(pkCols, c)
		}
	}
	return cols, pkCols, nil
}

// Schema 取完整列定义。与 TableMeta 的区别：要 COLUMN_TYPE（float(10,2)、
// varchar(64)）而不是 DATA_TYPE——前者变了会让同一个值渲染出不同字符串，
// 是假差异来源；后者只要类型名一致就行。
func (s *DbSide) Schema(db, table string) ([]ColumnDef, error) {
	rows, err := s.db.QueryContext(s.queryContext(),
		"SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
		db, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ColumnDef
	for rows.Next() {
		var name, dtype string
		var ctype sql.NullString
		if err := rows.Scan(&name, &dtype, &ctype); err != nil {
			return nil, err
		}
		ct := dtype
		if ctype.Valid && ctype.String != "" {
			ct = ctype.String
		}
		out = append(out, ColumnDef{Name: name, DataType: dtype, ColumnType: ct})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s 侧不存在表 %s.%s", s.label, db, table)
	}
	return out, nil
}

// MinMaxPK 取主键区间与总行数。用 MIN/MAX 而不是 ORDER BY LIMIT 1：
// 分片表上聚合能下推，排序取首行反而可能拉全表。
func (s *DbSide) MinMaxPK(db, table, pk string) (*int64, *int64, int64, error) {
	q := core.QuoteIdent
	sqlText := fmt.Sprintf("SELECT MIN(%s), MAX(%s), COUNT(*) FROM %s.%s",
		q(pk), q(pk), q(db), q(table))

	var minV, maxV sql.NullInt64
	var cnt int64
	if err := s.db.QueryRowContext(s.queryContext(), sqlText).
		Scan(&minV, &maxV, &cnt); err != nil {
		return nil, nil, 0, err
	}
	var lo, hi *int64
	if minV.Valid {
		v := minV.Int64
		lo = &v
	}
	if maxV.Valid {
		v := maxV.Int64
		hi = &v
	}
	return lo, hi, cnt, nil
}

// Fingerprint 按桶算指纹。一条 SQL 一个桶、串行执行：大表几百个桶时慢，
// 但结果稳定、便于按桶重试。
func (s *DbSide) Fingerprint(db, table, pk string, buckets []core.Bucket) ([]BucketFP, error) {
	cols, _, err := s.TableMeta(db, table)
	if err != nil {
		return nil, err
	}
	sqlText := core.BucketSQL(db, table, cols, pk, true)

	ctx := s.queryContext()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	out := make([]BucketFP, 0, len(buckets))
	for _, b := range buckets {
		if err := s.waitForQuery(); err != nil {
			return nil, err
		}
		var n, h, sum sql.NullInt64
		if err := conn.QueryRowContext(ctx, sqlText, b.Lo, b.Hi).
			Scan(&n, &h, &sum); err != nil {
			return nil, fmt.Errorf("桶 [%d,%d] 查询失败：%w", b.Lo, b.Hi, err)
		}
		out = append(out, BucketFP{
			Lo: b.Lo, Hi: b.Hi,
			N: n.Int64, H: h.Int64, S: sum.Int64,
		})
	}
	return out, nil
}

// Rows 取一个桶内全部行的 (主键 → CRC32)，分页拉完。
// 桶内数据量可控，直接建成 map 放内存，不做流式归并，出错也好查。
func (s *DbSide) Rows(db, table, pk string, lo, hi int64, limit int) (map[string]int64, error) {
	cols, _, err := s.TableMeta(db, table)
	if err != nil {
		return nil, err
	}
	sqlText := core.RowSQL(db, table, cols, pk)

	ctx := s.queryContext()
	out := make(map[string]int64)
	after := lo
	for {
		if err := s.waitForQuery(); err != nil {
			return nil, err
		}
		rows, err := s.db.QueryContext(ctx, sqlText, lo, hi, after, limit)
		if err != nil {
			return nil, err
		}
		got := 0
		var lastPK string
		for rows.Next() {
			var k string
			var h sql.NullInt64
			if err := rows.Scan(&k, &h); err != nil {
				rows.Close()
				return nil, err
			}
			out[k] = h.Int64
			lastPK = k
			got++
		}
		rows.Close()
		if got == 0 || got < limit {
			break
		}
		// 游标推进。必须用上一页最后一行的主键，不能用 after+1 ——
		// 主键不连续时空转很多轮，而主键是负数时 +1 还会错。
		n, err := strconv.ParseInt(lastPK, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("主键 %q 不是整数，无法翻页", lastPK)
		}
		if n <= after {
			// 游标没前进说明该列有重复值（checkPK 应已拦住），继续翻会死循环，这里兜底。
			return nil, fmt.Errorf("翻页游标未前进（主键 %q 重复？）", lastPK)
		}
		after = n
	}
	return out, nil
}

// intNoWidth 整型集合：显示宽度（int(11)）在新版本已移除，跨版本比较不算差异。
var intNoWidth = map[string]bool{
	"tinyint": true, "smallint": true, "mediumint": true, "int": true,
	"integer": true, "bigint": true, "bit": true,
}

var reColumnType = regexp.MustCompile(`^([a-z]+)\((\d+)\)(\s.*)?$`)

// NormColumnType 把 COLUMN_TYPE 归一化到可跨版本比较的形态：只抹整型的显示宽度。
// varchar(64)、float(10,2)、unsigned、字符集后缀等原样保留——它们直接决定取值
// 与渲染，放宽就会掩盖真实差异。
func NormColumnType(columnType string) string {
	t := strings.ToLower(strings.TrimSpace(columnType))
	m := reColumnType.FindStringSubmatch(t)
	if m != nil && intNoWidth[m[1]] {
		s := m[1]
		if m[3] != "" {
			s += m[3]
		}
		return strings.TrimSpace(s)
	}
	return t
}

// DiffSchema 比对两端列定义，返回差异描述，空列表表示一致。
// 比列集合、列顺序、每列完整定义三件事。顺序必须一致——指纹按 CONCAT_WS 顺序拼接，
// 顺序或 COLUMN_TYPE 不同都表现为整表假差异，且无法从差异桶反推，只能先比结构。
func DiffSchema(srcCols, dstCols []ColumnDef) []string {
	toPairs := func(cols []ColumnDef) ([]string, map[string]string) {
		names := make([]string, 0, len(cols))
		m := make(map[string]string, len(cols))
		for _, c := range cols {
			names = append(names, c.Name)
			m[c.Name] = NormColumnType(c.ColumnType)
		}
		return names, m
	}
	sName, sDef := toPairs(srcCols)
	dName, dDef := toPairs(dstCols)

	var diffs []string

	var onlySrc, onlyDst []string
	dSet := make(map[string]bool, len(dName))
	for _, n := range dName {
		dSet[n] = true
	}
	sSet := make(map[string]bool, len(sName))
	for _, n := range sName {
		sSet[n] = true
	}
	for _, n := range sName {
		if !dSet[n] {
			onlySrc = append(onlySrc, n)
		}
	}
	for _, n := range dName {
		if !sSet[n] {
			onlyDst = append(onlyDst, n)
		}
	}
	if len(onlySrc) > 0 {
		diffs = append(diffs, "目标端缺列："+strings.Join(onlySrc, "、"))
	}
	if len(onlyDst) > 0 {
		diffs = append(diffs, "目标端多列："+strings.Join(onlyDst, "、"))
	}

	// 共有列的顺序：源端顺序筛出共有列 vs 目标端顺序筛出共有列，两者应相同
	var sCommon, dCommon []string
	for _, n := range sName {
		if dSet[n] {
			sCommon = append(sCommon, n)
		}
	}
	for _, n := range dName {
		if sSet[n] {
			dCommon = append(dCommon, n)
		}
	}
	if strings.Join(sCommon, "\x00") != strings.Join(dCommon, "\x00") {
		diffs = append(diffs, "共有列的顺序不一致")
	}

	for _, n := range sCommon {
		if sDef[n] != dDef[n] {
			diffs = append(diffs, fmt.Sprintf("%s 定义不同：源端 %s，目标端 %s",
				n, sDef[n], dDef[n]))
		}
	}
	return diffs
}

// IntLike 判断主键取值是不是整数。分桶用等宽整数区间（分片表上可下推），
// 主键必须是整数；BIGINT UNSIGNED 转成字符串后仍是纯数字，按字符串判断即可。
func IntLike(v any) bool {
	switch v.(type) {
	case nil:
		return false
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	}
	s := strings.TrimSpace(fmt.Sprintf("%v", v))
	if s == "" {
		return false
	}
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// CheckPK 校验 pk 能不能用来对账，返回错误描述或空串。分桶与逐行下钻都按
// 「单个主键列」拼 SQL，复合主键、非整数主键不支持。不先拦住，SQL 会以
// `1054 Unknown column` 报错，与「--pk 选错」对不上。columns 为空表示拿不到
// 列清单，此时不判断，交给后续查询暴露错误。
func CheckPK(pk string, columns []core.Column, pkCols []string) string {
	if len(columns) == 0 {
		return ""
	}
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.Name
	}
	if len(pkCols) == 0 {
		return "该表没有主键，对账靠主键切桶与定位，无主键表无法对账"
	}
	found := false
	for _, n := range names {
		if n == pk {
			found = true
			break
		}
	}
	if !found {
		return fmt.Sprintf("表里没有列 %s（该表的主键是 %s），用 --pk 指定主键列",
			pk, strings.Join(pkCols, ","))
	}
	if len(pkCols) > 1 {
		return fmt.Sprintf("该表是复合主键（%s），对账只支持单列整数主键",
			strings.Join(pkCols, ","))
	}
	if pk != pkCols[0] {
		// --pk 指到非主键列时不报错、只会错：按该列 ORDER BY+LIMIT 翻页，列值重复时
		// `> after` 会整片跳过同值行、漏报差异。工具无法确认该列唯一，宁可拒绝。
		return fmt.Sprintf("%s 不是主键（该表主键是 %s）。对账靠主键切桶与分页，"+
			"用非唯一列翻页会漏行，漏掉的差异不会报出来",
			pk, strings.Join(pkCols, ","))
	}
	return ""
}

// sortStrings 稳定排序，仅用于输出。
func sortStrings(s []string) { sort.Strings(s) }
