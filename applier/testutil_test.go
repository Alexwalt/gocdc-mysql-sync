package applier

import (
	"context"
	"strconv"
	"strings"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// itoa 测试里拼位点字符串用。
func itoa(n int) string { return strconv.Itoa(n) }

// newTestServer 构造一个不连库的落库实例：错误分类、分组与缓存测试只用到
// 配置与指标，不需要真实连接。
func newTestServer() *Applier {
	return &Applier{
		Cfg: &Config{
			MetaDB:         "cdc_meta",
			MetaTTL:        60,
			MetaTTLProblem: 2,
			StrictCols:     true,
			Schemas:        map[string]bool{},
		},
		Metrics: newTestMetrics(),
	}
}

// fakeMySQLError 只实现 Number() 的 MySQL 错误替身，覆盖 mysqlErr 的第二条分支。
type fakeMySQLError struct {
	num uint16
	msg string
}

func (e *fakeMySQLError) Error() string  { return e.msg }
func (e *fakeMySQLError) Number() uint16 { return e.num }

// metaWithPK 构造一张带单列主键的表结构，extra 为其余列名。
func metaWithPK(pk string, extra ...string) *TableMeta {
	cols := append([]string{pk}, extra...)
	m := &TableMeta{
		PK:        []string{pk},
		ColType:   map[string]string{},
		ColFull:   map[string]string{},
		Generated: map[string]bool{},
		Writable:  cols,
	}
	for _, c := range cols {
		m.Columns = append(m.Columns, ColumnMeta{Name: c, DataType: "bigint"})
		m.ColType[c] = "bigint"
		m.ColFull[c] = "bigint"
	}
	return m
}

// stubMeta 把一批表结构塞进缓存，键为「库.表」。
func (s *Applier) stubMeta(tables map[string]*TableMeta) {
	for k, v := range tables {
		parts := strings.SplitN(k, ".", 2)
		if len(parts) != 2 {
			continue
		}
		putMetaCache(parts[0], parts[1], v)
	}
}

// reqCtx 测试用的 context。
//
// 不用 t.Context()：那是 Go 1.24 才有的方法，本项目钉在 1.23。
func reqCtx() context.Context { return context.Background() }

// newTestMetrics 构造一份登记过指标的收集器。
//
// 不能直接用 core.Metrics 零值：未登记的指标写入会被静默忽略，
// 测试里想看计数时就什么都读不到。
func newTestMetrics() *core.Metrics {
	m := core.NewMetrics("test")
	m.Declare("cdc_apply_apply_seconds", core.TypeSummary, "耗时")
	m.Declare("cdc_apply_last_batch_rows", core.TypeGauge, "最近一批行数")
	m.Declare("cdc_apply_rows_total", core.TypeCounter, "累计行数")
	m.Declare("cdc_apply_skipped_columns_total", core.TypeCounter, "跳过列数")
	m.Declare("cdc_apply_merged_groups", core.TypeCounter, "并发组数")
	return m
}
