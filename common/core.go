// Package core 提供读取侧、落库侧与对账工具共用的底层工具：时间、
// 规范 JSON、值归一化、分桶 SQL 与指标渲染。
//
// 同一份数据在各环节必须产出完全相同的字节（不只是语义等价），否则对账
// 指纹对不上：JSON 浮点不用科学计数、不做 HTML 转义、键序固定，时间微秒
// 补足 6 位，指标输出排序固定。
package core

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// TzOffset 时间戳时区偏移（小时），读 CDC_TZ_OFFSET 默认 8。容器里不装
// tzdata，用固定偏移拼时间字符串。
var TzOffset = func() int {
	if s := os.Getenv("CDC_TZ_OFFSET"); s != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return n
		}
	}
	return 8
}()

// tzDelta 固定时区偏移
func tzDelta() time.Duration { return time.Duration(TzOffset) * time.Hour }

// NowStr 返回 YYYY-MM-DD HH:MM:SS，时区由 CDC_TZ_OFFSET 决定。不用本机时区
// 直接 Format：容器默认 UTC，日志和业务时间会差 8 小时。
func NowStr() string {
	return time.Now().UTC().Add(tzDelta()).Format("2006-01-02 15:04:05")
}

// TzSuffix 把 TzOffset 渲染成 +08:00 形式。不能写死：偏移改了之后缀若不同步，
// 连接参数里的 time_zone 就与代码里的时间格式化自相矛盾。
func TzSuffix() string {
	sign := "+"
	off := TzOffset
	if off < 0 {
		sign = "-"
		off = -off
	}
	return fmt.Sprintf("%s%02d:00", sign, off)
}

// NowISO 返回当前时间的 ISO 字符串，时区后缀跟随时区配置。
func NowISO() string {
	return time.Now().UTC().Add(tzDelta()).Format("2006-01-02T15:04:05") + TzSuffix()
}
