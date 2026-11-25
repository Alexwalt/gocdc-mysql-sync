package core

// 极简指标收集器，输出 Prometheus 文本格式（version 0.0.4）。不引第三方库：
// 只需要计数器和瞬时值，自己拼格式完全可控。类型只支持 counter/gauge/summary，
// summary 用 _sum/_count 两个序列表达、不输出分位数（需要滑动窗口，本模块
// 不做）。输出顺序固定（指标按名排序、标签按 key 排序），两台机器的 /metrics
// 输出可以直接 diff 对照。

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// MetricsType 指标类型。
type MetricsType string

const (
	TypeCounter MetricsType = "counter"
	TypeGauge   MetricsType = "gauge"
	TypeSummary MetricsType = "summary"
)

// Metrics 指标收集器，并发安全。
type Metrics struct {
	prefix string
	mu     sync.RWMutex
	defs   map[string]metricDef
	vals   map[string]map[string]float64 // name -> {标签串: 值}
}

type metricDef struct {
	typ  MetricsType
	help string
}

// NewMetrics 创建收集器。prefix 只用于标识，序列名由调用方 Declare 时给全称。
func NewMetrics(prefix string) *Metrics {
	return &Metrics{
		prefix: prefix,
		defs:   make(map[string]metricDef),
		vals:   make(map[string]map[string]float64),
	}
}

// Declare 登记一个指标。未登记就写入会被忽略，避免拼错名字产生野指标。
func (m *Metrics) Declare(name string, typ MetricsType, help string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.defs[name] = metricDef{typ: typ, help: help}
	if m.vals[name] == nil {
		m.vals[name] = make(map[string]float64)
	}
}

// labelStr 把 {"op": "c"} 渲染成 {op="c"}，按 key 排序保证输出稳定。
func labelStr(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	items := make([]string, 0, len(keys))
	for _, k := range keys {
		v := strings.ReplaceAll(labels[k], `\`, `\\`)
		v = strings.ReplaceAll(v, `"`, `\"`)
		items = append(items, fmt.Sprintf(`%s="%s"`, k, v))
	}
	return "{" + strings.Join(items, ",") + "}"
}

// Inc 计数器累加。
func (m *Metrics) Inc(name string, labels map[string]string, delta float64) {
	key := labelStr(labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.defs[name]; !ok {
		return
	}
	d := m.vals[name]
	if d == nil {
		d = make(map[string]float64)
		m.vals[name] = d
	}
	d[key] += delta
}

// Inc1 计数器加一。
func (m *Metrics) Inc1(name string, labels map[string]string) { m.Inc(name, labels, 1) }

// Set 瞬时值直接赋值。
func (m *Metrics) Set(name string, labels map[string]string, value float64) {
	key := labelStr(labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.defs[name]; !ok {
		return
	}
	d := m.vals[name]
	if d == nil {
		d = make(map[string]float64)
		m.vals[name] = d
	}
	d[key] = value
}

// Observe 把一次观测并入 <name>_sum 与 <name>_count 两个序列。
func (m *Metrics) Observe(name string, labels map[string]string, value float64) {
	base := labelStr(labels)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.defs[name]; !ok {
		return
	}
	for _, kv := range []struct {
		suffix string
		v      float64
	}{{"_sum", value}, {"_count", 1}} {
		nm := name + kv.suffix
		d := m.vals[nm]
		if d == nil {
			d = make(map[string]float64)
			m.vals[nm] = d
		}
		d[base] += kv.v
	}
}

// Snapshot 返回一份当前值的副本，供 /metrics 之外的地方（如 /health）使用。
func (m *Metrics) Snapshot() map[string]map[string]float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]map[string]float64, len(m.vals))
	for k, v := range m.vals {
		inner := make(map[string]float64, len(v))
		for kk, vv := range v {
			inner[kk] = vv
		}
		out[k] = inner
	}
	return out
}

// Render 渲染成 Prometheus 文本格式（version 0.0.4）。summary 只有 _sum/_count
// 两个序列不输出分位数（本链路看推送总耗时与次数，平均值够定位问题）。注意
// summary 家族不能再给 _sum/_count 写单独 TYPE 行，同一族两种类型解析器会报错。
func (m *Metrics) Render() string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.defs))
	for name := range m.defs {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		def := m.defs[name]
		b.WriteString(fmt.Sprintf("# HELP %s %s\n", name, def.help))
		b.WriteString(fmt.Sprintf("# TYPE %s %s\n", name, def.typ))

		switch def.typ {
		case TypeSummary:
			for _, suffix := range []string{"_sum", "_count"} {
				nm := name + suffix
				vals := m.vals[nm]
				b.WriteString(renderOne(nm, vals))
			}
		default:
			b.WriteString(renderOne(name, m.vals[name]))
		}
	}
	return b.String()
}

// renderOne 渲染一个序列。无样本时输出 "name 0" 占位：指标已声明还没数据时
// 看板看到线在 0 而不是「无数据」，避免误判成抓取失败。
func renderOne(name string, vals map[string]float64) string {
	if len(vals) == 0 {
		return name + " 0\n"
	}
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, labels := range keys {
		b.WriteString(name)
		b.WriteString(labels)
		b.WriteString(" ")
		b.WriteString(FormatNum(vals[labels]))
		b.WriteString("\n")
	}
	return b.String()
}

// FormatNum 数值格式化：整数不输出小数点（否则看板上同一指标在整数与浮点
// 间来回跳变，难看清趋势），浮点保留到合理位数。
func FormatNum(v float64) string {
	// 判据必须排除「绝对值小于 1 的非零值」：1e-7 转 int64 得 0，
	// v == float64(int64(v)) 就会成立，1e-7 被格式化成 "0"、微秒级耗时显示成 0 秒。
	if v == float64(int64(v)) && v < 1e15 && v > -1e15 && (v == 0 || v >= 1 || v <= -1) {
		return fmt.Sprintf("%d", int64(v))
	}
	// %.6f 会把 1e-7 变成 0.000000，小于 1e-4 时改用 %g 的科学计数。
	if v != 0 && (math.Abs(v) < 1e-4) {
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	s := fmt.Sprintf("%.6f", v)
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	return s
}
