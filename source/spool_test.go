package source

// 本地事务缓存的测试。
//
// # 为什么有这个功能（2026-11-16，用户需求）
//
// 生产源库是 PolarDB，binlog 只保留 4 份，更早的会被归档到别处——
// 归档后 RDS 实例上就读不到了。所以「网络断了就慢慢重试，实在不行
// 从源库重读」在生产上走不通：等网络恢复时，那段 binlog 可能已经没了。
//
// 内存里只留 2MB 的批，进程一重启就没了。落盘是唯一的兜底。

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newTestSpool(t *testing.T, keep time.Duration, maxBytes int64) *Spool {
	t.Helper()
	dir := t.TempDir()
	sp := NewSpool(dir, keep, maxBytes)
	if !sp.Enabled() {
		t.Fatal("spool 应处于启用状态")
	}
	return sp
}

func mkTxn(file string, pos int64, ops ...Rec) *TxnItem {
	return &TxnItem{
		BatchID:    file + ":" + spoolTestPos(pos),
		CommitFile: file,
		CommitPos:  pos,
		Ops:        ops,
		PlainBytes: 100,
	}
}

func spoolTestPos(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

// TestSpoolDisabledWhenDirEmpty 目录为空时不启用，所有方法安全返回。
func TestSpoolDisabledWhenDirEmpty(t *testing.T) {
	if NewSpool("", 0, 0).Enabled() {
		t.Error("空目录应不启用")
	}

	// nil 接收者也不能 panic——测试里大量 `&Subscriber{}` 直接构造，
	// spool 就是 nil
	var nilSp *Spool
	if nilSp.Enabled() {
		t.Error("nil spool 应返回 false")
	}
	if err := nilSp.Write(mkTxn("f", 1)); err != nil {
		t.Errorf("nil spool Write 应返回 nil，实际 %v", err)
	}
	if got, err := nilSp.List(); got != nil || err != nil {
		t.Errorf("nil spool List 应返回 nil,nil，实际 %v,%v", got, err)
	}
	nilSp.Remove("f", 1)
	nilSp.RemoveUpTo("f", 1)
	if n, err := nilSp.Cleanup(); n != 0 || err != nil {
		t.Errorf("nil spool Cleanup 应返回 0,nil，实际 %d,%v", n, err)
	}
	if c, b := nilSp.Stats(); c != 0 || b != 0 {
		t.Errorf("nil spool Stats 应返回 0,0，实际 %d,%d", c, b)
	}
}

// TestSpoolWriteListRoundTrip 写入后能原样读回。
func TestSpoolWriteListRoundTrip(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	op := NewRec("c", "app_db", "t_user", "mysql-bin.000001:100",
		map[string]any{"id": 1, "name": "中文"}, nil)
	if err := sp.Write(mkTxn("mysql-bin.000001", 100, op)); err != nil {
		t.Fatalf("写入失败：%v", err)
	}

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if len(list) != 1 {
		t.Fatalf("应有 1 个事务，实际 %d", len(list))
	}
	got := list[0]
	if got.CommitFile != "mysql-bin.000001" || got.CommitPos != 100 {
		t.Errorf("位点不对：%s:%d", got.CommitFile, got.CommitPos)
	}
	if got.BatchID != "mysql-bin.000001:100" {
		t.Errorf("BatchID 不对：%q", got.BatchID)
	}
	if len(got.Ops) != 1 {
		t.Fatalf("ops 数量不对：%d", len(got.Ops))
	}
	row, ok := got.Ops[0]["row"].(map[string]any)
	if !ok {
		t.Fatalf("ops[0] 里应有 row，实际 %v", got.Ops[0])
	}
	if row["name"] != "中文" {
		t.Errorf("中文没保住：%v", row["name"])
	}
}

// TestSpoolListOrdered 列出的顺序必须按位点升序。
//
// 重放依赖这个顺序：乱序会让接收端看到错乱的时间序。
func TestSpoolListOrdered(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	// 故意乱序写入
	for _, pos := range []int64{300, 100, 200} {
		if err := sp.Write(mkTxn("mysql-bin.000001", pos)); err != nil {
			t.Fatalf("写入 %d 失败：%v", pos, err)
		}
	}

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	want := []int64{100, 200, 300}
	if len(list) != len(want) {
		t.Fatalf("数量 %d，期望 %d", len(list), len(want))
	}
	for i, w := range want {
		if list[i].CommitPos != w {
			t.Errorf("第 %d 个位点 %d，期望 %d", i, list[i].CommitPos, w)
		}
	}
}

// TestSpoolCrossFileOrder 跨 binlog 文件也要有序。
func TestSpoolCrossFileOrder(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	items := []struct {
		file string
		pos  int64
	}{
		{"mysql-bin.000002", 100},
		{"mysql-bin.000001", 900},
		{"mysql-bin.000002", 50},
		{"mysql-bin.000001", 100},
	}
	for _, it := range items {
		if err := sp.Write(mkTxn(it.file, it.pos)); err != nil {
			t.Fatalf("写入失败：%v", err)
		}
	}

	list, _ := sp.List()
	want := []struct {
		file string
		pos  int64
	}{
		{"mysql-bin.000001", 100},
		{"mysql-bin.000001", 900},
		{"mysql-bin.000002", 50},
		{"mysql-bin.000002", 100},
	}
	if len(list) != len(want) {
		t.Fatalf("数量 %d，期望 %d", len(list), len(want))
	}
	for i, w := range want {
		if list[i].CommitFile != w.file || list[i].CommitPos != w.pos {
			t.Errorf("第 %d 个是 %s:%d，期望 %s:%d",
				i, list[i].CommitFile, list[i].CommitPos, w.file, w.pos)
		}
	}
}

// TestSpoolRemove 删除单个缓存。
func TestSpoolRemove(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("f", 100))
	sp.Write(mkTxn("f", 200))

	sp.Remove("f", 100)

	list, _ := sp.List()
	if len(list) != 1 {
		t.Fatalf("应剩 1 个，实际 %d", len(list))
	}
	if list[0].CommitPos != 200 {
		t.Errorf("剩下的应是 200，实际 %d", list[0].CommitPos)
	}
}

// TestSpoolRemoveUpTo 删除位点及之前的全部。
//
// 位点推进后调用，一次扫过去能顺带清掉历史残留。
func TestSpoolRemoveUpTo(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	for _, pos := range []int64{100, 200, 300, 400} {
		sp.Write(mkTxn("f", pos))
	}

	sp.RemoveUpTo("f", 200)

	list, _ := sp.List()
	if len(list) != 2 {
		t.Fatalf("应剩 2 个，实际 %d", len(list))
	}
	if list[0].CommitPos != 300 || list[1].CommitPos != 400 {
		t.Errorf("剩余位点不对：%d, %d", list[0].CommitPos, list[1].CommitPos)
	}
}

// TestSpoolRemoveUpToOtherFile 只删指定文件及之前的，不动更新的文件。
func TestSpoolRemoveUpToOtherFile(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("mysql-bin.000001", 100))
	sp.Write(mkTxn("mysql-bin.000002", 100))

	sp.RemoveUpTo("mysql-bin.000001", 999)

	list, _ := sp.List()
	if len(list) != 1 {
		t.Fatalf("应剩 1 个，实际 %d", len(list))
	}
	if list[0].CommitFile != "mysql-bin.000002" {
		t.Errorf("剩下的应是 000002，实际 %s", list[0].CommitFile)
	}
}

// TestSpoolCleanupByAge 超过保留期的要删掉。
func TestSpoolCleanupByAge(t *testing.T) {
	sp := newTestSpool(t, 1*time.Hour, 0)
	sp.Write(mkTxn("f", 100))
	sp.Write(mkTxn("f", 200))

	// 把其中一个文件的修改时间改到 2 小时前
	old := filepath.Join(sp.dir, spoolFileName("f", 100))
	past := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatalf("改时间失败：%v", err)
	}

	removed, err := sp.Cleanup()
	if err != nil {
		t.Fatalf("清理失败：%v", err)
	}
	if removed != 1 {
		t.Errorf("应删 1 个，实际 %d", removed)
	}

	list, _ := sp.List()
	if len(list) != 1 || list[0].CommitPos != 200 {
		t.Errorf("剩下的应是 200，实际 %v", list)
	}
}

// TestSpoolCleanupBySize 超大小上限时从旧到新删。
func TestSpoolCleanupBySize(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	// 写 5 个，每个约 200 字节
	for i := int64(1); i <= 5; i++ {
		rec := NewRec("c", "s", "t", "f:1",
			map[string]any{"id": i, "pad": "0123456789012345678901234567890123456789"}, nil)
		sp.Write(mkTxn("f", i*100, rec))
	}

	// 先量一次实际大小
	_, total := sp.Stats()
	if total == 0 {
		t.Fatal("缓存应有内容")
	}

	// 把上限设成总量的 40%，应该删掉大半
	sp.maxBytes = total * 2 / 5

	if _, err := sp.Cleanup(); err != nil {
		t.Fatalf("清理失败：%v", err)
	}

	_, after := sp.Stats()
	if after > sp.maxBytes {
		t.Errorf("清理后 %d 仍超上限 %d", after, sp.maxBytes)
	}

	// 剩下的必须是最新的（从旧到新删）
	list, _ := sp.List()
	for _, it := range list {
		if it.CommitPos <= 100 {
			t.Errorf("最旧的（位点 100）应被删掉，实际还在")
		}
	}
}

// TestSpoolStats 统计数量与字节数。
func TestSpoolStats(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	if c, b := sp.Stats(); c != 0 || b != 0 {
		t.Errorf("空目录应返回 0,0，实际 %d,%d", c, b)
	}

	sp.Write(mkTxn("f", 100))
	sp.Write(mkTxn("f", 200))

	c, b := sp.Stats()
	if c != 2 {
		t.Errorf("数量应 2，实际 %d", c)
	}
	if b <= 0 {
		t.Errorf("字节数应大于 0，实际 %d", b)
	}
}

// TestSpoolIgnoresBadFiles 目录里的非缓存文件要跳过，不能报错。
func TestSpoolIgnoresBadFiles(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("f", 100))

	// 放几个不该被当成缓存的文件
	os.WriteFile(filepath.Join(sp.dir, "readme.txt"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(sp.dir, "noext"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(sp.dir, "abc.tmp"), []byte("x"), 0o644)

	list, err := sp.List()
	if err != nil {
		t.Fatalf("不该报错：%v", err)
	}
	if len(list) != 1 {
		t.Errorf("应只有 1 个缓存，实际 %d", len(list))
	}

	c, _ := sp.Stats()
	if c != 1 {
		t.Errorf("Stats 应只数缓存文件，实际 %d", c)
	}
}

// TestSpoolCorruptFileSkipped 坏文件跳过，不影响其它缓存重放。
//
// 单个文件损坏（磁盘错误、写到一半断电）不该让整个同步起不来。
func TestSpoolCorruptFileSkipped(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("f", 100))
	sp.Write(mkTxn("f", 300))

	// 中间插一个坏文件
	bad := filepath.Join(sp.dir, spoolFileName("f", 200))
	os.WriteFile(bad, []byte("{这不是合法 JSON"), 0o644)

	list, err := sp.List()
	if err != nil {
		t.Fatalf("不该因单个坏文件报错：%v", err)
	}
	if len(list) != 2 {
		t.Errorf("应跳过坏文件、保留 2 个，实际 %d", len(list))
	}
}

// TestSpoolOverwrite 同一位置写两次以最后一次为准。
//
// 重放时同一事务可能被写多次（重试、重启），覆盖写是安全的。
func TestSpoolOverwrite(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	rec1 := NewRec("c", "s", "t", "f:1", map[string]any{"v": "第一次"}, nil)
	sp.Write(mkTxn("f", 100, rec1))

	rec2 := NewRec("c", "s", "t", "f:1", map[string]any{"v": "第二次"}, nil)
	sp.Write(mkTxn("f", 100, rec2))

	list, _ := sp.List()
	if len(list) != 1 {
		t.Fatalf("应只有 1 个文件，实际 %d", len(list))
	}
	row, ok := list[0].Ops[0]["row"].(map[string]any)
	if !ok {
		t.Fatalf("ops[0] 里应有 row，实际 %v", list[0].Ops[0])
	}
	if row["v"] != "第二次" {
		t.Errorf("应保留最后一次写入，实际 %v", row["v"])
	}
}

// TestSpoolFileNameParse 文件名解析与位点还原。
func TestSpoolFileNameParse(t *testing.T) {
	cases := []struct {
		file string
		pos  int64
	}{
		{"mysql-bin.000001", 4},
		{"mysql-bin.000001", 123456789},
		{"binlog.000999", 9999999999},
	}
	for _, c := range cases {
		name := spoolFileName(c.file, c.pos)
		f, p, ok := parseSpoolFileName(name)
		if !ok {
			t.Errorf("%q 应能解析", name)
			continue
		}
		if f != c.file || p != c.pos {
			t.Errorf("%q 解析成 %s:%d，期望 %s:%d", name, f, p, c.file, c.pos)
		}
	}
}

// TestSpoolFileNameSortable 文件名排序必须与位点排序一致。
//
// List 依赖文件名字典序预排，位点补零就是为了这个。
func TestSpoolFileNameSortable(t *testing.T) {
	positions := []int64{1, 9, 10, 99, 100, 1000, 999999999}
	prev := ""
	for _, p := range positions {
		name := spoolFileName("f", p)
		if prev != "" && name <= prev {
			t.Errorf("文件名排序错：%q 应在 %q 之后", name, prev)
		}
		prev = name
	}
}
