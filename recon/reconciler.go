package recon

// 对账主流程。

import (
	"fmt"
	"sort"
	"strings"
	"time"

	core "github.com/alexwalt/gocdc-mysql-sync/common"
)

// TableResult 一张表的对账结果。
type TableResult struct {
	Table string `json:"table"`
	PK    string `json:"pk"`
	// PKType 主键的 SQL 类型（bigint / int / varchar 等），供简报区分
	// 「主键 id」与「业务主键 order_no」（见 Brief.keyLabel）。
	PKType      string         `json:"pk_type,omitempty"`
	Chunk       int64          `json:"chunk"`
	Buckets     int            `json:"buckets"`
	RowsSrc     int64          `json:"rows_src"`
	RowsDst     int64          `json:"rows_dst"`
	DiffBuckets int            `json:"diff_buckets"`
	DiffByKind  map[string]int `json:"diff_by_kind,omitempty"`
	RowDiffs    []RowDiff      `json:"row_diffs,omitempty"`
	Drilled     int            `json:"drilled"`
	DrillCut    bool           `json:"drill_truncated,omitempty"`
	Consistent  bool           `json:"consistent"`
	SchemaDiff  []string       `json:"schema_diff,omitempty"`
	Seconds     float64        `json:"seconds"`
	Error       string         `json:"error,omitempty"`
}

// RowDiff 一个差异桶的下钻结果。
type RowDiff struct {
	Lo      int64    `json:"lo"`
	Hi      int64    `json:"hi"`
	Kind    string   `json:"kind"`
	Note    string   `json:"note,omitempty"`
	OnlySrc []string `json:"only_src,omitempty"`
	OnlyDst []string `json:"only_dst,omitempty"`
	Changed []string `json:"changed,omitempty"`
	Counts  *Counts  `json:"counts,omitempty"`
}

// Counts 差异行的数量（列表本身可能被截断）。
type Counts struct {
	OnlySrc int `json:"only_src"`
	OnlyDst int `json:"only_dst"`
	Changed int `json:"changed"`
}

// Options 对账选项。
type Options struct {
	Chunk    int64 // 每桶主键宽度
	Drill    bool  // 是否下钻差异桶
	MaxDrill int   // 最多下钻几个桶
	Page     int   // 下钻翻页大小
	Logf     func(string, ...any)
}

// BucketDiff 一个差异桶。
type BucketDiff struct {
	Lo   int64
	Hi   int64
	Kind string // missing / extra / count / hash
}

// CompareBuckets 比较两端桶指纹，返回差异桶。四种差异的含义：
//
//	missing  源端有、目标端整桶为空（同步断了或漏推）
//	extra    目标端有、源端整桶为空（源端删了但没同步，或历史残留）
//	count    行数不同
//	hash     行数相同但指纹不同，有行被改过（最需要下钻定位）
func CompareBuckets(src, dst []BucketFP) []BucketDiff {
	// 以区间为键对齐。两端用的桶范围是同一个并集，所以键应该一一对应。
	type key struct{ lo, hi int64 }
	sm := make(map[key]BucketFP, len(src))
	dm := make(map[key]BucketFP, len(dst))
	for _, b := range src {
		sm[key{b.Lo, b.Hi}] = b
	}
	for _, b := range dst {
		dm[key{b.Lo, b.Hi}] = b
	}

	keys := make([]key, 0, len(sm)+len(dm))
	seen := make(map[key]bool, len(sm)+len(dm))
	for k := range sm {
		if !seen[k] {
			keys = append(keys, k)
			seen[k] = true
		}
	}
	for k := range dm {
		if !seen[k] {
			keys = append(keys, k)
			seen[k] = true
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].lo != keys[j].lo {
			return keys[i].lo < keys[j].lo
		}
		return keys[i].hi < keys[j].hi
	})

	var out []BucketDiff
	for _, k := range keys {
		a, hasS := sm[k]
		b, hasD := dm[k]
		// 区间键只在一侧出现：另一侧按 n=0 处理，语义与上面一致
		if !hasS {
			if b.N > 0 {
				out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "extra"})
			}
			continue
		}
		if !hasD {
			if a.N > 0 {
				out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "missing"})
			}
			continue
		}
		// 判定顺序很关键：整桶为空要先判。若先判 an != bn，源端有行、目标端 0 行
		// 会被归成 count，掩盖「整桶丢失」——missing/extra 的运维含义（同步断/漏推
		// 整段）与 count（个别行不一致）完全不同。
		if a.N == 0 && b.N > 0 {
			out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "extra"})
			continue
		}
		if b.N == 0 && a.N > 0 {
			out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "missing"})
			continue
		}
		if a.N != b.N {
			out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "count"})
			continue
		}
		if a.N == 0 {
			// 两端都空，一致
			continue
		}
		if a.H != b.H || a.S != b.S {
			out = append(out, BucketDiff{Lo: k.lo, Hi: k.hi, Kind: "hash"})
		}
	}
	return out
}

// ReconTable 对一张表做完整对账。流程：确认 --pk 可用 → 比列定义（不一致时指纹
// 差异多半是假的）→ 取区间与行数 → 按并集生成等宽桶（各外扩一桶宽）→ 算指纹 →
// 比较 → 差异桶下钻到行（可选）。
func ReconTable(src, dst Side, db, table, pk string, opt Options) *TableResult {
	t0 := time.Now()
	if opt.Logf == nil {
		opt.Logf = func(string, ...any) {}
	}
	if opt.Chunk < 1 {
		opt.Chunk = 5000
	}
	if opt.Page < 1 {
		opt.Page = 1000
	}

	r := &TableResult{
		Table: fmt.Sprintf("%s.%s", db, table),
		PK:    pk,
		Chunk: opt.Chunk,
	}
	finish := func() *TableResult {
		r.Seconds = float64(int64(time.Since(t0).Seconds()*1000)) / 1000
		return r
	}
	fail := func(format string, args ...any) *TableResult {
		r.Error = fmt.Sprintf(format, args...)
		r.Consistent = false
		return finish()
	}

	// --- 1. 先确认 --pk 可用：主键选错时每条 SQL 都报 1054，真正原因被淹掉 ---
	cols, pkCols, err := src.TableMeta(db, table)
	if err != nil {
		opt.Logf("WARN %s 列清单读取失败，跳过主键校验：%v", r.Table, err)
		cols, pkCols = nil, nil
	}
	if e := CheckPK(pk, cols, pkCols); e != "" {
		return fail("%s", e)
	}

	// 记录主键类型：简报里区分「整数主键」与「业务主键」用；拿不到时留空，不影响出主键值。
	for _, c := range cols {
		if c.Name == pk {
			r.PKType = strings.ToLower(c.Type)
			break
		}
	}

	// --- 2. 先比列定义：两端不同时指纹差异多半是假的，先说清原因；取不到就跳过 ---
	if sc, e1 := src.Schema(db, table); e1 == nil {
		if dc, e2 := dst.Schema(db, table); e2 == nil {
			r.SchemaDiff = DiffSchema(sc, dc)
		} else {
			opt.Logf("WARN %s 目标端列定义读取失败：%v", r.Table, e2)
		}
	} else {
		opt.Logf("WARN %s 源端列定义读取失败：%v", r.Table, e1)
	}
	if len(r.SchemaDiff) > 0 {
		opt.Logf("%s 两端列定义不一致，下面的指纹差异可能全部由此产生：", r.Table)
		for _, d := range r.SchemaDiff {
			opt.Logf("  " + d)
		}
	}

	// --- 3. 两端各取区间与行数 ---
	sMin, sMax, sCnt, err := src.MinMaxPK(db, table, pk)
	if err != nil {
		return fail("源端取主键区间失败：%v", err)
	}
	dMin, dMax, dCnt, err := dst.MinMaxPK(db, table, pk)
	if err != nil {
		return fail("目标端取主键区间失败：%v", err)
	}

	r.RowsSrc, r.RowsDst = sCnt, dCnt
	// 行数以 MinMaxPK 的 COUNT 为准；后面的指纹求和只是兜底，防止某些版本
	// 拿不到精确行数时出现「目标端 0 行」却判一致的矛盾输出。

	if sCnt == 0 && dCnt == 0 && sMin == nil && dMin == nil {
		r.Consistent = true
		opt.Logf("%s 两端都为空，视为一致", r.Table)
		return finish()
	}

	// 主键不是整数就直接说清楚：不拦会在 BucketRanges 的 int 转换处抛错，信息对不上。
	for _, v := range []*int64{sMin, sMax, dMin, dMax} {
		if v != nil && !IntLike(*v) {
			return fail("主键 %s 的取值 %d 不是整数。对账按等宽整数区间切桶，"+
				"不支持字符串/UUID/二进制主键", pk, *v)
		}
	}

	// --- 4. 生成桶：区间取两端并集，再各向外扩一个桶宽 ---
	// 目标端有而源端已删的行可能落在源端区间之外，不外扩会漏掉且定位不到。
	var buckets []core.Bucket
	if sMin == nil && dMin == nil {
		// 两端都拿不到边界（表为空或主键全 NULL），退化成一个覆盖全表的桶
		buckets = []core.Bucket{{Lo: -1, Hi: 1<<63 - 1}}
	} else {
		lo := int64(0)
		first := true
		for _, v := range []*int64{sMin, dMin} {
			if v != nil && (first || *v < lo) {
				lo = *v
				first = false
			}
		}
		hi := int64(0)
		first = true
		for _, v := range []*int64{sMax, dMax} {
			if v != nil && (first || *v > hi) {
				hi = *v
				first = false
			}
		}
		var err error
		buckets, err = core.BucketRanges(lo-opt.Chunk, hi+opt.Chunk, opt.Chunk, 200000)
		if err != nil {
			return fail("分桶失败：%v", err)
		}
	}
	r.Buckets = len(buckets)
	opt.Logf("%s 切成 %d 个桶（每桶主键宽 %d）", r.Table, len(buckets), opt.Chunk)

	// --- 5. 两侧算指纹 ---
	sFP, err := src.Fingerprint(db, table, pk, buckets)
	if err != nil {
		return fail("源端算指纹失败：%v", err)
	}
	dFP, err := dst.Fingerprint(db, table, pk, buckets)
	if err != nil {
		return fail("目标端算指纹失败：%v", err)
	}

	// 行数为 0 时用桶指纹求和兜底
	if r.RowsSrc == 0 {
		var sum int64
		for _, b := range sFP {
			sum += b.N
		}
		if sum > 0 {
			r.RowsSrc = sum
		}
	}
	if r.RowsDst == 0 {
		var sum int64
		for _, b := range dFP {
			sum += b.N
		}
		if sum > 0 {
			r.RowsDst = sum
		}
	}
	// 行数补齐之后再打印，此时的值才是准的
	opt.Logf("%s 源端 %d 行，目标端 %d 行", r.Table, r.RowsSrc, r.RowsDst)

	// --- 6. 比较 ---
	diffs := CompareBuckets(sFP, dFP)
	r.DiffBuckets = len(diffs)

	if len(diffs) > 0 {
		byKind := map[string]int{}
		for _, d := range diffs {
			byKind[d.Kind]++
		}
		r.DiffByKind = byKind
		opt.Logf("%s 差异桶 %d 个：", r.Table, len(diffs))
		kinds := make([]string, 0, len(byKind))
		for k := range byKind {
			kinds = append(kinds, k)
		}
		sort.Strings(kinds)
		for _, k := range kinds {
			opt.Logf("  %s: %d 个桶", k, byKind[k])
		}
	} else {
		opt.Logf("%s 桶指纹全部一致", r.Table)
	}

	// --- 7. 下钻：只钻 hash/count 两类；missing/extra 桶级结论已是最终结论，逐行拉只撑大报告 ---
	if opt.Drill && len(diffs) > 0 {
		var targets []BucketDiff
		for _, d := range diffs {
			if d.Kind == "hash" || d.Kind == "count" {
				targets = append(targets, d)
			}
		}
		total := len(targets)
		if total > opt.MaxDrill {
			targets = targets[:opt.MaxDrill]
			r.DrillCut = true
			opt.Logf("WARN 差异桶超过 --max-drill=%d，只下钻了前 %d 个",
				opt.MaxDrill, opt.MaxDrill)
		}
		r.Drilled = len(targets)

		for _, d := range targets {
			a, err := src.Rows(db, table, pk, d.Lo, d.Hi, opt.Page)
			if err != nil {
				opt.Logf("WARN 源端下钻 [%d,%d] 失败：%v", d.Lo, d.Hi, err)
				continue
			}
			b, err := dst.Rows(db, table, pk, d.Lo, d.Hi, opt.Page)
			if err != nil {
				opt.Logf("WARN 目标端下钻 [%d,%d] 失败：%v", d.Lo, d.Hi, err)
				continue
			}

			var onlySrc, onlyDst, changed []string
			for k, hv := range a {
				if hb, ok := b[k]; !ok {
					onlySrc = append(onlySrc, k)
				} else if hv != hb {
					changed = append(changed, k)
				}
			}
			for k := range b {
				if _, ok := a[k]; !ok {
					onlyDst = append(onlyDst, k)
				}
			}
			sortStrings(onlySrc)
			sortStrings(onlyDst)
			sortStrings(changed)

			if len(onlySrc) == 0 && len(onlyDst) == 0 && len(changed) == 0 {
				// 桶级指纹不等但行级一致：数据在变或桶边界刚好差一行，记一条不下结论。
				r.RowDiffs = append(r.RowDiffs, RowDiff{
					Lo: d.Lo, Hi: d.Hi, Kind: "unstable",
					Note: "桶指纹不等但行级一致，可能比对期间源库仍在写入，建议低峰重跑",
				})
				continue
			}

			rd := RowDiff{
				Lo: d.Lo, Hi: d.Hi, Kind: d.Kind,
				OnlySrc: truncList(onlySrc, 200),
				OnlyDst: truncList(onlyDst, 200),
				Changed: truncList(changed, 200),
				Counts: &Counts{
					OnlySrc: len(onlySrc), OnlyDst: len(onlyDst),
					Changed: len(changed),
				},
			}
			r.RowDiffs = append(r.RowDiffs, rd)
		}
	}

	r.Consistent = len(diffs) == 0 && r.RowsSrc == r.RowsDst
	return finish()
}

// truncList 只保留前 n 项；数量记在 Counts 里，报告不塞几千个主键。
func truncList(s []string, n int) []string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// Summary 生成一句话结论。
func (r *TableResult) Summary() string {
	if r.Error != "" {
		return fmt.Sprintf("%s  FAIL  %s", r.Table, r.Error)
	}
	if r.Consistent {
		return fmt.Sprintf("%s  OK    源端 %d 行 / 目标端 %d 行，%d 个桶全部一致  %.2fs",
			r.Table, r.RowsSrc, r.RowsDst, r.Buckets, r.Seconds)
	}
	parts := []string{}
	parts = append(parts, fmt.Sprintf("%s  DIFF  源端 %d 行 / 目标端 %d 行，差异桶 %d/%d",
		r.Table, r.RowsSrc, r.RowsDst, r.DiffBuckets, r.Buckets))
	if len(r.DiffByKind) > 0 {
		var kinds []string
		for k := range r.DiffByKind {
			kinds = append(kinds, k)
		}
		sort.Strings(kinds)
		var seg []string
		for _, k := range kinds {
			seg = append(seg, fmt.Sprintf("%s=%d", k, r.DiffByKind[k]))
		}
		parts = append(parts, "（"+strings.Join(seg, " ")+"）")
	}
	if len(r.SchemaDiff) > 0 {
		parts = append(parts, "\n  注意：两端列定义不一致，差异可能全部由此产生")
	}
	return strings.Join(parts, "")
}
