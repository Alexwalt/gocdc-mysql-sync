package applier

// 后台清理线程：只清过期的去重记录。
//
// 只靠启动时清一次不够：进程连续跑几十天，_cdc_applied 会持续增长，
// 需定时循环按保留期清理。

import (
	"context"
	"time"
)

// GCLoop 定时清理过期去重记录。
func GCLoop(ctx context.Context, a *Applier, interval int) {
	if interval <= 0 {
		interval = 3600
	}
	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := a.PurgeApplied(ctx); err != nil {
				LogErr("清理去重记录失败：%v", err)
			} else if n > 0 {
				Log("清理过期去重记录 %d 行", n)
			}
		}
	}
}
