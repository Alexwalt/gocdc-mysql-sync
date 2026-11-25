package applier

// 落库核心：读表结构、拼 SQL、执行操作。
//
// 每个函数生成的 SQL 必须确定：对账靠两侧 SQL 一致保证可比，否则某些类型
// （如 DATE_FORMAT 格式串、CAST 层数）会产生假差异。

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// unknownWarnMu / unknownWarnedAt 限流：同一张表 60 秒内只打一条「跳过未知列」日志，
// 否则一次批量同步会把日志刷满，真正的问题被淹掉。
var (
	unknownWarnMu   sync.Mutex
	unknownWarnedAt = map[string]time.Time{}
)

// WarnSkippedColumns 记录因目标表缺列而被跳过的列（严格校验关闭时才会走到）。
func WarnSkippedColumns(db, table string, unknown []string) {
	if len(unknown) == 0 {
		return
	}
	key := db + "." + table
	now := time.Now()
	unknownWarnMu.Lock()
	last, ok := unknownWarnedAt[key]
	if ok && now.Sub(last) < time.Minute {
		unknownWarnMu.Unlock()
		return
	}
	unknownWarnedAt[key] = now
	unknownWarnMu.Unlock()
	LogWarn(" %s.%s 目标表缺少列 %v，已跳过（CDC_STRICT_COLUMNS=0）", db, table, unknown)
}

// Op 一条变更记录。用 map 而不是结构体：报文字段随版本增减，map 能容忍
// 未知字段，已知字段用下面的常量取。
type Op = map[string]any

// 报文字段名。与采集端约定，不能改。
const (
	OpCreate = "c"
	OpUpdate = "u"
	OpDelete = "d"
	OpDDL    = "ddl"
)

// LoadMeta 读一张表的结构。命中缓存直接返回。列顺序必须稳定：两端算指纹时
// CONCAT_WS 参数顺序一致才不会同一行算出不同 CRC32，按 ORDINAL_POSITION 排序保证。
func (s *Applier) LoadMeta(ctx context.Context, db, table string) (*TableMeta, error) {
	return s.loadMetaOn(ctx, nil, db, table)
}

// queryer 是 *sql.DB / *sql.Tx / *sql.Conn 的公共子集。
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// loadMetaOn 在指定连接上读表结构。q 为 nil 时走连接池。
//
// 必须复用调用方（ApplyBatch 并发组）的事务连接：池上限与并发组数接近，各组若再
// 各自借连接查表结构，最坏需要两倍于池上限的连接，后到的组阻塞在借连接上并连带
// 拖住 HTTP handler；复用还保证读到的结构与事务内看到的一致。
func (s *Applier) loadMetaOn(ctx context.Context, q queryer, db, table string) (*TableMeta, error) {
	if m, ok := getMetaCache(db, table, s.Cfg.MetaTTL, s.Cfg.MetaTTLProblem); ok {
		return m, nil
	}
	if s.DB == nil {
		// 防御：DB 未初始化时明确报错而非 nil panic——panic 虽被 recover 兜住，
		// 但栈噪音会掩盖真正原因（配置没加载 / 建连失败）。
		return nil, NewApplyError(500, "no_db", "目标库连接未初始化")
	}

	// 优先复用调用方给的连接；没给就从池里借一个。
	var conn *sql.Conn
	if q == nil {
		var err error
		conn, err = s.DB.Conn(ctx)
		if err != nil {
			return nil, fmt.Errorf("读取表结构时建连失败：%w", err)
		}
		defer conn.Close()
		q = conn
	}

	rows, err := q.QueryContext(ctx,
		"SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, EXTRA, COLUMN_TYPE "+
			"FROM information_schema.COLUMNS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
		db, table)
	if err != nil {
		return nil, fmt.Errorf("查 information_schema 失败：%w", err)
	}
	defer rows.Close()

	m := &TableMeta{
		ColType:   map[string]string{},
		ColFull:   map[string]string{},
		Generated: map[string]bool{},
	}
	for rows.Next() {
		var name, dataType, nullable, extra, fullType string
		if err := rows.Scan(&name, &dataType, &nullable, &extra, &fullType); err != nil {
			return nil, err
		}
		if fullType == "" {
			fullType = dataType
		}
		m.Columns = append(m.Columns, ColumnMeta{
			Name: name, DataType: dataType, FullType: fullType,
			Nullable: strings.EqualFold(nullable, "YES"), Extra: extra,
		})
		m.ColType[name] = dataType
		m.ColFull[name] = fullType
		if isGeneratedCol(extra) {
			m.Generated[name] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(m.Columns) == 0 {
		return nil, ErrTableMissing(db, table)
	}

	pkRows, err := q.QueryContext(ctx,
		"SELECT COLUMN_NAME FROM information_schema.STATISTICS "+
			"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' "+
			"ORDER BY SEQ_IN_INDEX", db, table)
	if err != nil {
		return nil, err
	}
	defer pkRows.Close()
	for pkRows.Next() {
		var c string
		if err := pkRows.Scan(&c); err != nil {
			return nil, err
		}
		m.PK = append(m.PK, c)
	}
	for _, col := range m.Columns {
		if !m.Generated[col.Name] {
			m.Writable = append(m.Writable, col.Name)
		}
	}

	// 外键：用于冲突键判定（见 TableMeta.ForeignKeys 的注释）。
	// REFERENTIAL_CONSTRAINTS 与 KEY_COLUMN_USAGE 必须按约束名 JOIN：
	// 只查后者拿不到约束方向，只查前者拿不到列名。
	fkRows, err := q.QueryContext(ctx,
		"SELECT k.CONSTRAINT_NAME, k.COLUMN_NAME, k.REFERENCED_TABLE_NAME,"+
			"       k.REFERENCED_COLUMN_NAME "+
			"FROM information_schema.KEY_COLUMN_USAGE k "+
			"JOIN information_schema.REFERENTIAL_CONSTRAINTS r "+
			"  ON r.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA "+
			" AND r.CONSTRAINT_NAME = k.CONSTRAINT_NAME "+
			"WHERE k.TABLE_SCHEMA=? AND k.TABLE_NAME=? "+
			"  AND k.REFERENCED_TABLE_NAME IS NOT NULL "+
			"ORDER BY k.CONSTRAINT_NAME, k.ORDINAL_POSITION", db, table)
	if err != nil {
		// 查不到外键不算致命（低版本/代理层可能不暴露这两张表）：退回无外键，只少一层保护。
		LogErr("读取 %s.%s 外键定义失败（按无外键处理）：%v", db, table, err)
	} else {
		defer fkRows.Close()
		byName := map[string]*ForeignKey{}
		var order []string
		for fkRows.Next() {
			var name, col, refTable, refCol string
			if err := fkRows.Scan(&name, &col, &refTable, &refCol); err != nil {
				break
			}
			fk, ok := byName[name]
			if !ok {
				fk = &ForeignKey{Name: name, RefTable: refTable}
				byName[name] = fk
				order = append(order, name)
			}
			fk.Columns = append(fk.Columns, col)
			fk.RefCols = append(fk.RefCols, refCol)
		}
		for _, n := range order {
			m.ForeignKeys = append(m.ForeignKeys, *byName[n])
		}
	}

	putMetaCache(db, table, m)
	return m, nil
}

// PickColumns 从报文行里挑出目标表真实存在的列，返回 (列名列表, 值列表)，
// 列名顺序取自报文行的插入顺序，两端一致。
//
//   - 报文有、目标表没有的列：StrictCols 为真时拒批，暴露「源端加了列但目标端
//     没执行 DDL」这种最常见的不同步故障。
//   - 目标表有、报文没有的列：不写，交给目标表默认值（源端删列后的正常现象）。
func (s *Applier) PickColumns(m *TableMeta, row map[string]any, db, table string,
	order []string) ([]string, []any, error) {

	var cols []string
	var vals []any
	var unknown []string

	// 按 order（报文键原始顺序）遍历而非 map：Go 随机遍历会让 SQL 列序每次不同，破坏确定性。
	seen := map[string]bool{}
	for _, k := range order {
		v, ok := row[k]
		if !ok {
			continue
		}
		seen[k] = true
		if m.IsGenerated(k) {
			continue
		}
		if m.HasColumn(k) {
			cols = append(cols, k)
			vals = append(vals, v)
		} else {
			unknown = append(unknown, k)
		}
	}

	if len(unknown) > 0 {
		// 缺列 = 结构正在变化，标「可疑」改用短 TTL：运维补完 DDL 后最多 MetaTTLProblem 秒自愈。
		MarkMetaSuspicious(db, table)
		if s.Cfg.StrictCols {
			sort.Strings(unknown)
			return nil, nil, NewApplyError(409, "column_missing",
				"%s.%s 缺少列 %s（源端可能已变更表结构，需先在目标端执行同一条 DDL）",
				db, table, strings.Join(unknown, ","))
		}
		s.Metrics.Inc("cdc_apply_skipped_columns_total", nil, float64(len(unknown)))
		WarnSkippedColumns(db, table, unknown)
	} else {
		ClearMetaSuspicious(db, table)
	}
	return cols, vals, nil
}

// SQLInsert 生成 upsert 语句。
//
// 用 ON DUPLICATE KEY UPDATE 而非裸 INSERT：全量 dump 与增量之间必然有一段重放数据，
// upsert 让重放幂等。只有主键列时退化成 `pk=VALUES(pk)` 空更新，语义等价于 INSERT IGNORE。
func SQLInsert(db, table string, cols, pk []string) string {
	q := core.QuoteIdent
	nonPK := diffCols(cols, pk)
	ph := make([]string, len(cols))
	for i := range cols {
		ph[i] = "?"
	}
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = q(c)
	}
	head := fmt.Sprintf("INSERT INTO %s.%s (%s) VALUES (%s)",
		q(db), q(table), strings.Join(quoted, ", "), strings.Join(ph, ", "))

	if len(nonPK) > 0 {
		return head + " ON DUPLICATE KEY UPDATE " + valuesSet(nonPK)
	}
	if len(pk) > 0 {
		return head + " ON DUPLICATE KEY UPDATE " + valuesSet(pk)
	}
	return head
}

func valuesSet(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = fmt.Sprintf("%s=VALUES(%s)", core.QuoteIdent(c), core.QuoteIdent(c))
	}
	return strings.Join(parts, ", ")
}

// SQLUpdate 生成按主键更新的语句。没有可写列时返回空串。
//
// setPK=false（默认）把主键列从 SET 里排除（主键没变没必要重写）。setPK=true 给
// 「UPDATE 改了主键值」用：`UPDATE t SET id=2 WHERE id=1` —— 若仍排除 id，
// 行主键留在 1，与源端的「主键 2 + 新值」既不是同一行也没法对上，只有对账能发现。
// WHERE 一侧永远由调用方传前镜像的主键值，与本函数的 setPK 无关。
func SQLUpdate(db, table string, cols, pk []string, setPK bool) string {
	q := core.QuoteIdent
	setsCols := cols
	if !setPK {
		setsCols = diffCols(cols, pk)
	}
	if len(setsCols) == 0 {
		return ""
	}
	sets := make([]string, len(setsCols))
	for i, c := range setsCols {
		sets[i] = q(c) + "=?"
	}
	where := make([]string, len(pk))
	for i, c := range pk {
		where[i] = q(c) + "=?"
	}
	return fmt.Sprintf("UPDATE %s.%s SET %s WHERE %s",
		q(db), q(table), strings.Join(sets, ", "), strings.Join(where, " AND "))
}

// SQLDelete 生成按主键删除的语句。
func SQLDelete(db, table string, pk []string) string {
	q := core.QuoteIdent
	where := make([]string, len(pk))
	for i, c := range pk {
		where[i] = q(c) + "=?"
	}
	return fmt.Sprintf("DELETE FROM %s.%s WHERE %s",
		q(db), q(table), strings.Join(where, " AND "))
}

// diffCols 返回 a 中不在 b 里的元素，保持 a 的顺序。
func diffCols(a, b []string) []string {
	set := make(map[string]bool, len(b))
	for _, x := range b {
		set[x] = true
	}
	var out []string
	for _, x := range a {
		if !set[x] {
			out = append(out, x)
		}
	}
	return out
}

// BindValue 把报文里的值转换成驱动能绑定的类型。
//
// 采集端的类型归一化是为了 JSON 序列化而非直接写库，两类值必须在这里还原，
// 否则数据静默写错：JSON 列（归一化后是 map/slice）还原成 JSON 文本交给目标列
// 解析；二进制列（归一化后是 hex 字符串）还原成原始字节，直接绑字符串会把这串
// 字符的 ASCII 码写进去。其余类型（整数、字符串、DECIMAL 字符串、时间字符串）
// MySQL 会按列定义自行转换，原样绑即可。
func BindValue(value any, dataType string) any {
	if value == nil {
		return nil
	}

	// 目标列是二进制类型（BIT / VARBINARY / BLOB）时，无论上游给的是
	// 十六进制字符串还是数字，都要转成字节再绑。
	//
	// bit 列收到字符串/数字就报 1406 Data too long，必须给字节（实测 0x01 可用，
	// '01' 与 1 均报 1406）。而 go-mysql 解出的 bit(1) 值是数字，归一化原样保留，
	// 所以数字这条路径也必须处理。
	if isBinaryType(normalizeTypeName(dataType)) {
		switch v := value.(type) {
		// ⚠️ json.Number 必须放在 string 之前匹配：报文经 UseNumber 解码后所有数字
		// 都是 json.Number，落到函数末尾 return value 会被驱动当字符串发出 → bit 报 1406。
		// 注意 json.Number 是 `type Number string`，type switch 里不会匹配 case string。
		case json.Number:
			// 先尝试按整数转字节；转不动就按十六进制字符串处理
			if n, err := v.Int64(); err == nil {
				return intToBitBytes(n)
			}
			if raw, err := hexDecode(string(v)); err == nil {
				return raw
			}
			return string(v)
		case string:
			if raw, err := hexDecode(v); err == nil {
				return raw
			}
			// 不是合法十六进制：上游没按约定归一化，原样绑让库报错比写错数据强
			return v
		case int64:
			return intToBitBytes(v)
		case int:
			return intToBitBytes(int64(v))
		case uint64:
			return intToBitBytes(int64(v))
		case uint:
			return intToBitBytes(int64(v))
		case float64:
			// JSON 解码出来的数字可能是 float64
			return intToBitBytes(int64(v))
		case bool:
			if v {
				return []byte{1}
			}
			return []byte{0}
		}
	}

	switch v := value.(type) {
	case map[string]any, []any:
		b, err := json.Marshal(v)
		if err != nil {
			return value
		}
		return string(b)
	case *core.OrderedMap:
		b, err := core.MarshalCanonical(v)
		if err != nil {
			return value
		}
		return string(b)
	case string:
		return v
	}
	return value
}

func isBinaryType(t string) bool {
	switch t {
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob",
		"bit", "geometry", "point", "linestring", "polygon",
		"multipoint", "multilinestring", "multipolygon", "geometrycollection":
		return true
	}
	return false
}

// normalizeTypeName 把 "bit(1)" / " VARCHAR(50) " 归一成 "bit" / "varchar"。
func normalizeTypeName(t string) string {
	t = strings.ToLower(strings.TrimSpace(t))
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = strings.TrimSpace(t[:i])
	}
	return t
}

// intToBitBytes 把整数转成 BIT 列能接受的字节形式。
//
// BIT(n) 存储大端字节串（bit(1)→1 字节 … bit(64)→8 字节），MySQL 对多余的高位
// 零字节宽容（BIT(1) 插 8 字节 0x…01 也能成功），统一用 8 字节大端对 1~64 位都
// 正确；传少会截断高位，宁多勿少。
func intToBitBytes(v int64) []byte {
	u := uint64(v)
	b := make([]byte, 8)
	for i := 7; i >= 0; i-- {
		b[i] = byte(u & 0xff)
		u >>= 8
	}
	return b
}

func hexDecode(s string) ([]byte, error) {
	if len(s)%2 != 0 {
		return nil, fmt.Errorf("奇数长度")
	}
	out := make([]byte, len(s)/2)
	for i := 0; i < len(out); i++ {
		hi, ok1 := hexVal(s[i*2])
		lo, ok2 := hexVal(s[i*2+1])
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("非十六进制字符")
		}
		out[i] = hi<<4 | lo
	}
	return out, nil
}

func hexVal(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// OrderedRow 报文行 + 键顺序。必须有键顺序：Go map 遍历随机，直接用 map 拼 SQL
// 列序每次不同，两端 SQL 不一致且日志不可复现（不影响结果，但排障痛苦）。
type OrderedRow struct {
	Keys   []string
	Values map[string]any
}

// NewOrderedRow 从通用对象构造。
//
// 入参 map 的键顺序已丢（Go map 无序），只能按字典序固定，保证「每次一致」
// 而非「与源端一致」；真正的列序对齐靠 TableMeta.Columns（ORDINAL_POSITION），
// 本结构只影响 SQL 文本的列排列，不影响语义。
func NewOrderedRow(m map[string]any) *OrderedRow {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return &OrderedRow{Keys: keys, Values: m}
}

// planResult 一条 op 的规划结果。
type planResult struct {
	SQL    string // 要执行的语句，空表示无需执行
	Args   []any  // 参数
	Action string // c / u / d
	// Cols 是 SET/VALUES 实际用到的列，顺序与 Args 前 len(Cols) 个一一对应；合并时靠它判断能否并。
	Cols []string
}

// PlanOp 把一条 op 翻译成待执行的 SQL 与参数。
//
// 返回 planResult（SQL 为空表示无需执行，例如无变化的 UPDATE）。定位一律用
// 前镜像的主键：UPDATE 可能改主键值，用后镜像的新主键做 WHERE 定位不到行。
func (s *Applier) PlanOp(ctx context.Context, op Op, m *TableMeta, db, table string) (planResult, error) {
	kind := strOf(op["op"])
	switch kind {
	case OpCreate, OpUpdate:
		rm := asOrderedRow(op["row"])
		if rm == nil {
			return planResult{}, NewApplyError(400, "bad_op", "op 缺少 row")
		}
		row, order := rm.Values, rm.Keys
		cols, vals, err := s.PickColumns(m, row, db, table, order)
		if err != nil {
			return planResult{}, err
		}

		if kind == OpCreate {
			sql := SQLInsert(db, table, cols, m.PK)
			return planResult{SQL: sql, Args: bindAll(m, cols, vals),
				Action: OpCreate, Cols: cols}, nil
		}

		// UPDATE：定位用前镜像主键
		before := asMap(op["before"])
		if before == nil {
			before = row
		}
		pkVals, err := pkArgs(m, before, db, table, kind)
		if err != nil {
			return planResult{}, err
		}
		// 主键值是否被改动
		setPK := pkChanged(m, before, row)
		sql := SQLUpdate(db, table, cols, m.PK, setPK)
		if sql == "" {
			// 没有可写列：整行只有主键且主键没变，无需执行
			return planResult{}, nil
		}
		// 必须按 SQLUpdate 实际使用的列绑参：setPK=false 时主键被排除在 SET 外，
		// 仍绑全列会参数多一个，驱动报 "sql: expected N arguments, got M" 且不指向
		// 具体列。先建「列名→值」字典再按 SET 的列序取，避免依赖两个切片下标同步
		//（改了过滤顺序就会错位）。
		vb := make(map[string]any, len(cols))
		for i, c := range cols {
			vb[c] = vals[i]
		}
		setsCols := cols
		if !setPK {
			setsCols = diffCols(cols, m.PK)
		}
		args := make([]any, 0, len(setsCols)+len(m.PK))
		for _, c := range setsCols {
			args = append(args, BindValue(vb[c], m.ColType[c]))
		}
		args = append(args, pkVals...)
		return planResult{SQL: sql, Args: args, Action: OpUpdate, Cols: setsCols}, nil

	case OpDelete:
		before := asMap(op["before"])
		if before == nil {
			return planResult{}, NewApplyError(400, "bad_op", "delete 缺少 before 镜像")
		}
		pkVals, err := pkArgs(m, before, db, table, kind)
		if err != nil {
			return planResult{}, err
		}
		return planResult{SQL: SQLDelete(db, table, m.PK), Args: pkVals,
			Action: OpDelete}, nil
	}
	return planResult{}, NewApplyError(400, "bad_op", "未知的 op 类型：%s", kind)
}

// pkArgs 取前镜像里的主键值。
func pkArgs(m *TableMeta, before map[string]any, db, table, kind string) ([]any, error) {
	args := make([]any, 0, len(m.PK))
	for _, c := range m.PK {
		v, ok := before[c]
		if !ok {
			return nil, NewApplyError(409, "bad_op",
				"%s.%s 的 %s 记录缺少主键列 %s 的前镜像值", db, table, kind, c)
		}
		args = append(args, BindValue(v, m.ColType[c]))
	}
	return args, nil
}

// pkChanged 判断主键值是否被 UPDATE 改动。用字符串比较（报文已归一化，同类型可比）。
// 比不出差异按「未改」处理：多写一次主键无害，少写才丢数据，偏差方向安全。
func pkChanged(m *TableMeta, before, after map[string]any) bool {
	if before == nil || after == nil {
		return false
	}
	for _, c := range m.PK {
		b, ok1 := before[c]
		a, ok2 := after[c]
		if !ok1 || !ok2 {
			continue
		}
		if fmt.Sprintf("%v", b) != fmt.Sprintf("%v", a) {
			return true
		}
	}
	return false
}

// bindAll 按列顺序绑定值。
func bindAll(m *TableMeta, cols []string, vals []any) []any {
	out := make([]any, len(cols))
	for i, c := range cols {
		out[i] = BindValue(vals[i], m.ColType[c])
	}
	return out
}

// asMap 把通用对象转成 map。不是 map 时返回 nil。
func asMap(v any) map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

// asOrderedRow 从通用对象取行与键顺序。
func asOrderedRow(v any) *OrderedRow {
	switch x := v.(type) {
	case map[string]any:
		return NewOrderedRow(x)
	case *core.OrderedMap:
		out := &OrderedRow{Keys: x.Keys(), Values: map[string]any{}}
		for _, k := range x.Keys() {
			if vv, ok := x.Get(k); ok {
				out.Values[k] = vv
			}
		}
		return out
	}
	return nil
}

func strOf(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}

// intOf 取整数值，兼容 json.Number。
func intOf(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case string:
		var n int64
		_, err := fmt.Sscanf(x, "%d", &n)
		return n, err == nil
	}
	return 0, false
}

// RequireSinglePK 要求单列整数主键，用于对账分桶：区间语义要求主键可比较、可等宽
// 切分，复合/多列主键对账要换策略，明确拒绝而不是给出错误结果。
func RequireSinglePK(m *TableMeta, db, table string) (string, error) {
	if len(m.PK) != 1 {
		return "", NewApplyError(409, "no_pk",
			"%s.%s 的主键是 %d 列，对账分桶只支持单列整数主键",
			db, table, len(m.PK))
	}
	return m.PK[0], nil
}

// queryRow 便捷封装：取一行。
func queryRow(ctx context.Context, conn *sql.Conn, q string, args ...any) (*sql.Row, error) {
	return conn.QueryRowContext(ctx, q, args...), nil
}
