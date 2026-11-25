package source

// spool 的并发与边界测试。
//
// 缓存是「网络中断时唯一的副本」，所以对它最怕两件事：
//   1. 并发读写把文件写坏 → 重放时数据丢失
//   2. 清理逻辑误删还没推送的事务 → 数据丢失
// 这组测试专门压这两点。

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestSpoolConcurrentWrite 并发写入不损坏文件。
//
// 推送路径是单线程的，但清理协程与重放可能同时在跑。
func TestSpoolConcurrentWrite(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	const writers = 8
	const perWriter = 50

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				// 位点从 1 开始：spoolTestPos(0) 会产生 "0"，
				// 而 0 在真实位点里不会出现（binlog 位置从 4 起）
				pos := int64(id*1000 + i + 1)
				rec := NewRec("c", "s", "t", "f:"+spoolTestPos(pos),
					map[string]any{"id": pos, "w": id}, nil)
				if err := sp.Write(mkTxn("f", pos, rec)); err != nil {
					t.Errorf("写 %d 失败：%v", pos, err)
				}
			}
		}(w)
	}
	wg.Wait()

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if len(list) != writers*perWriter {
		t.Errorf("应有 %d 个，实际 %d", writers*perWriter, len(list))
	}

	// 每个文件都必须能完整解析（这是「不损坏」的直接证据）
	for _, it := range list {
		if it.CommitFile == "" || it.CommitPos == 0 {
			t.Errorf("有损坏的记录：%+v", it)
		}
		if len(it.Ops) == 0 {
			t.Errorf("位点 %d 的记录没有 ops", it.CommitPos)
		}
	}
}

// TestSpoolConcurrentWriteSamePos 同一位置并发写不崩、不产生半截文件。
func TestSpoolConcurrentWriteSamePos(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			rec := NewRec("c", "s", "t", "f:100", map[string]any{"v": v}, nil)
			sp.Write(mkTxn("f", 100, rec))
		}(i)
	}
	wg.Wait()

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if len(list) != 1 {
		t.Errorf("同一位置应只有 1 个文件，实际 %d", len(list))
	}
	if len(list) == 1 && len(list[0].Ops) == 0 {
		t.Error("记录内容损坏（ops 为空），可能是并发写没做原子改名")
	}
}

// TestSpoolConcurrentReadWrite 读写并发不崩。
func TestSpoolConcurrentReadWrite(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// 写
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(1); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			sp.Write(mkTxn("f", i, NewRec("c", "s", "t", "f", map[string]any{"i": i}, nil)))
			if i > 200 {
				return
			}
		}
	}()

	// 读
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if _, err := sp.List(); err != nil {
				t.Errorf("并发读失败：%v", err)
			}
		}
	}()

	wg.Wait()
	close(stop)

	// 最终所有文件都应可解析
	list, err := sp.List()
	if err != nil {
		t.Fatalf("最终读取失败：%v", err)
	}
	if len(list) < 50 {
		t.Errorf("应有较多记录，实际 %d", len(list))
	}
}

// TestSpoolCleanupKeepsNewest 超大小上限时保留最新的。
//
// 误删方向很重要：删旧的留新的，最坏是丢早期的（还能从源库补）；
// 反过来删新的留旧的，等于缓存完全失效。
func TestSpoolCleanupKeepsNewest(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	// 写 10 个，位点递增
	for i := int64(1); i <= 10; i++ {
		rec := NewRec("c", "s", "t", "f:"+spoolTestPos(i*100),
			map[string]any{"id": i, "pad": "0123456789012345678901234567890123456789"}, nil)
		sp.Write(mkTxn("f", i*100, rec))
	}

	_, total := sp.Stats()
	// 上限设成能留 3 个左右
	sp.maxBytes = total / 4

	if _, err := sp.Cleanup(); err != nil {
		t.Fatalf("清理失败：%v", err)
	}

	list, _ := sp.List()
	if len(list) == 0 {
		t.Fatal("不该全删光")
	}

	// 最后一个位点必须还在（最新的不能删）
	maxPos := int64(0)
	for _, it := range list {
		if it.CommitPos > maxPos {
			maxPos = it.CommitPos
		}
	}
	if maxPos != 1000 {
		t.Errorf("最新的（位点 1000）应保留，实际最大位点 %d", maxPos)
	}

	// 剩下的应该都比较大（从最旧的开始删）
	for _, it := range list {
		if it.CommitPos < 300 {
			t.Errorf("位点 %d 太旧，应该已经被删", it.CommitPos)
		}
	}
}

// TestSpoolCleanupZeroLimits 上限为 0 表示不限制，不该删任何东西。
func TestSpoolCleanupZeroLimits(t *testing.T) {
	sp := newTestSpool(t, 0, 0) // 无保留期、无大小上限

	for i := int64(1); i <= 5; i++ {
		sp.Write(mkTxn("f", i*100))
	}

	removed, err := sp.Cleanup()
	if err != nil {
		t.Fatalf("清理失败：%v", err)
	}
	if removed != 0 {
		t.Errorf("无限制时不该删，实际删了 %d", removed)
	}
	if c, _ := sp.Stats(); c != 5 {
		t.Errorf("应保留 5 个，实际 %d", c)
	}
}

// TestSpoolRemoveUpToExactBoundary 位点正好等于边界时要删掉。
//
// 「已确认」的语义是「位点及之前都完成了」，边界值本身也已完成。
// 留着会造成无限累积。
func TestSpoolRemoveUpToExactBoundary(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	for _, pos := range []int64{100, 200, 300} {
		sp.Write(mkTxn("f", pos))
	}

	sp.RemoveUpTo("f", 200)

	list, _ := sp.List()
	if len(list) != 1 {
		t.Fatalf("应剩 1 个，实际 %d", len(list))
	}
	if list[0].CommitPos != 300 {
		t.Errorf("剩下的应是 300，实际 %d", list[0].CommitPos)
	}
}

// TestSpoolLargePayload 大事务（一个事务几百 KB）能正确存取。
func TestSpoolLargePayload(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	// 构造一个 300KB 的事务
	big := make([]byte, 300*1024)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	rec := NewRec("c", "s", "t", "f:100",
		map[string]any{"id": 1, "blob": string(big)}, nil)

	if err := sp.Write(mkTxn("f", 100, rec)); err != nil {
		t.Fatalf("写大事务失败：%v", err)
	}

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if len(list) != 1 {
		t.Fatalf("应有 1 个，实际 %d", len(list))
	}
	row, ok := list[0].Ops[0]["row"].(map[string]any)
	if !ok {
		t.Fatal("ops[0] 里应有 row")
	}
	got, _ := row["blob"].(string)
	if len(got) != len(big) {
		t.Errorf("大内容长度变了：%d → %d", len(big), len(got))
	}
}

// TestSpoolSpecialCharsInContent 内容里的特殊字符（引号、换行、unicode）不破坏 JSON。
func TestSpoolSpecialCharsInContent(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	tricky := "引号\" 单引号' 反斜杠\\ 换行\n制表\t emoji😀 null字符\u0000"
	rec := NewRec("c", "s", "t", "f:100", map[string]any{"v": tricky}, nil)
	sp.Write(mkTxn("f", 100, rec))

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	row := list[0].Ops[0]["row"].(map[string]any)
	if row["v"] != tricky {
		t.Errorf("特殊字符没保住：\n期望 %q\n实际 %q", tricky, row["v"])
	}
}

// TestSpoolStatsAfterRemove 删除后统计要更新。
func TestSpoolStatsAfterRemove(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("f", 100))
	sp.Write(mkTxn("f", 200))

	if c, _ := sp.Stats(); c != 2 {
		t.Fatalf("应 2 个，实际 %d", c)
	}

	sp.Remove("f", 100)
	if c, _ := sp.Stats(); c != 1 {
		t.Errorf("删除后应 1 个，实际 %d", c)
	}
}

// TestSpoolDirNotExist 目录不存在时 List/Stats/Cleanup 都要安全。
//
// 首次启动、目录被清理工具删掉等情况。
func TestSpoolDirNotExist(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "not-created-yet")
	sp := NewSpool(dir, time.Hour, 1024)

	// 目录还不存在
	if list, err := sp.List(); err != nil || list != nil {
		t.Errorf("目录不存在时 List 应返回 nil,nil，实际 %v,%v", list, err)
	}
	if c, b := sp.Stats(); c != 0 || b != 0 {
		t.Errorf("目录不存在时 Stats 应返回 0,0，实际 %d,%d", c, b)
	}
	if n, err := sp.Cleanup(); n != 0 || err != nil {
		t.Errorf("目录不存在时 Cleanup 应返回 0,nil，实际 %d,%v", n, err)
	}

	// Write 应能自动建目录
	if err := sp.Write(mkTxn("f", 100)); err != nil {
		t.Errorf("应能自动建目录：%v", err)
	}
	if c, _ := sp.Stats(); c != 1 {
		t.Errorf("写入后应有 1 个，实际 %d", c)
	}
}

// TestSpoolRemoveNonExistent 删不存在的文件不崩。
func TestSpoolRemoveNonExistent(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Remove("f", 99999)     // 不存在
	sp.RemoveUpTo("g", 99999) // 不存在
	// 不该 panic
}

// TestSpoolTempFileCleanup 写入成功后不该留下 .tmp 文件。
func TestSpoolTempFileCleanup(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	for i := int64(1); i <= 5; i++ {
		sp.Write(mkTxn("f", i*100))
	}

	entries, err := os.ReadDir(sp.dir)
	if err != nil {
		t.Fatalf("读目录失败：%v", err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" {
			t.Errorf("残留临时文件：%s", e.Name())
		}
	}
}

// TestSpoolManyFiles List 在大数量下仍正确排序。
func TestSpoolManyFiles(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	const n = 300
	for i := int64(1); i <= n; i++ {
		sp.Write(mkTxn("f", i*7)) // 间隔写，验证排序不是靠插入顺序
	}

	list, err := sp.List()
	if err != nil {
		t.Fatalf("读取失败：%v", err)
	}
	if len(list) != n {
		t.Fatalf("应有 %d 个，实际 %d", n, len(list))
	}

	for i := 1; i < len(list); i++ {
		if list[i].CommitPos <= list[i-1].CommitPos {
			t.Fatalf("排序错误：第 %d 个位点 %d 不大于前一个 %d",
				i, list[i].CommitPos, list[i-1].CommitPos)
		}
	}
}

// TestSpoolCrossFileManyFiles 跨多个 binlog 文件的排序。
func TestSpoolCrossFileManyFiles(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)

	// 三个文件，各 5 个位置，乱序写入
	files := []string{"mysql-bin.000001", "mysql-bin.000002", "mysql-bin.000003"}
	for fi := len(files) - 1; fi >= 0; fi-- {
		for p := int64(5); p >= 1; p-- {
			sp.Write(mkTxn(files[fi], p*100))
		}
	}

	list, _ := sp.List()
	if len(list) != len(files)*5 {
		t.Fatalf("应有 %d 个，实际 %d", len(files)*5, len(list))
	}

	// 验证按文件序 + 位点序
	wantFile := 0
	wantPos := int64(100)
	for i, it := range list {
		if it.CommitFile != files[wantFile] {
			t.Fatalf("第 %d 个文件应为 %s，实际 %s", i, files[wantFile], it.CommitFile)
		}
		if it.CommitPos != wantPos {
			t.Fatalf("第 %d 个位点应为 %d，实际 %d", i, wantPos, it.CommitPos)
		}
		wantPos += 100
		if wantPos > 500 {
			wantPos = 100
			wantFile++
		}
	}
}

// TestSpoolIndexesByPos 文件名里带位点便于排查（不是纯哈希）。
func TestSpoolIndexesByPos(t *testing.T) {
	sp := newTestSpool(t, 24*time.Hour, 0)
	sp.Write(mkTxn("mysql-bin.000042", 9876543))

	entries, _ := os.ReadDir(sp.dir)
	if len(entries) != 1 {
		t.Fatalf("应有 1 个文件，实际 %d", len(entries))
	}
	name := entries[0].Name()

	// 文件名里应能看到位点，便于 ls 一眼看出卡在哪
	if !containsStr(name, "9876543") {
		t.Errorf("文件名应包含位点便于排查，实际 %q", name)
	}
}

func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}

// TestSpoolWriteErrorNotFatal 写入失败返回错误但不 panic。
func TestSpoolWriteErrorNotFatal(t *testing.T) {
	// 用一个不可写的路径
	dir := filepath.Join(t.TempDir(), "ro")
	if err := os.MkdirAll(dir, 0o500); err != nil {
		t.Skip("无法创建只读目录")
	}
	sp := NewSpool(dir, time.Hour, 1024)

	err := sp.Write(mkTxn("f", 100))
	if err == nil {
		t.Log("以 root 运行时可能仍可写，跳过断言")
	}
	// 无论如何不该 panic
	_ = fmt.Sprint(err)
}
