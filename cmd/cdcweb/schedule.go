package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"
)

type taskSchedule struct {
	Mode     string         `json:"mode"`
	At       string         `json:"at,omitempty"`
	Time     string         `json:"time,omitempty"`
	Days     []time.Weekday `json:"days,omitempty"`
	Interval int            `json:"interval_minutes,omitempty"`
	Duration int            `json:"duration_minutes,omitempty"`
}

var chinaTime = time.FixedZone("Asia/Shanghai", 8*3600)

func (s taskSchedule) validate(jobMode string, replace bool) error {
	if s.Mode == "" || s.Mode == "manual" {
		return nil
	}
	if s.Duration < 0 || s.Duration > 1440 {
		return errors.New("运行窗口须在 0–1440 分钟之间")
	}
	if jobMode == "full" && !replace && s.Mode != "once" {
		return errors.New("仅全量任务支持指定时间首次导入；循环覆盖尚未启用")
	}
	if s.Mode == "once" {
		if _, err := time.Parse(time.RFC3339, s.At); err != nil {
			return errors.New("请输入有效的首次执行时间")
		}
		return nil
	}
	if s.Duration < 1 && jobMode != "full" {
		return errors.New("循环增量任务须配置运行窗口")
	}
	switch s.Mode {
	case "daily", "weekly":
		if _, err := time.Parse("15:04", s.Time); err != nil {
			return errors.New("请输入北京时间 HH:mm")
		}
		if s.Mode == "weekly" {
			if len(s.Days) == 0 || len(s.Days) > 7 {
				return errors.New("请选择执行星期")
			}
			for _, d := range s.Days {
				if d < time.Sunday || d > time.Saturday {
					return errors.New("星期值有误")
				}
			}
		}
	case "interval":
		if s.Interval < 5 || s.Interval > 10080 || s.Duration > s.Interval {
			return errors.New("间隔须为 5–10080 分钟，且不少于运行窗口")
		}
	default:
		return errors.New("请选择有效的调度类型")
	}
	return nil
}

func (s taskSchedule) due(now, created time.Time) time.Time {
	window := time.Duration(s.Duration) * time.Minute
	if window == 0 {
		window = 10 * time.Minute
	}
	switch s.Mode {
	case "once":
		slot, _ := time.Parse(time.RFC3339, s.At)
		if !slot.After(now) {
			return slot
		}
	case "daily", "weekly":
		local := now.In(chinaTime)
		t, _ := time.Parse("15:04", s.Time)
		today := time.Date(local.Year(), local.Month(), local.Day(), t.Hour(), t.Minute(), 0, 0, chinaTime)
		for _, slot := range []time.Time{today, today.AddDate(0, 0, -1)} {
			if !slot.Before(created) && !slot.After(now) && now.Before(slot.Add(window)) &&
				(s.Mode == "daily" || slices.Contains(s.Days, slot.Weekday())) {
				return slot
			}
		}
	case "interval":
		every := time.Duration(s.Interval) * time.Minute
		if every > 0 && now.Sub(created) >= every {
			slot := created.Add(now.Sub(created) / every * every)
			if now.Before(slot.Add(time.Duration(s.Duration) * time.Minute)) {
				return slot
			}
		}
	}
	return time.Time{}
}

func (m *jobRunner) startJob(job managedJob, slot time.Time) error {
	if m.active != "" || m.ctx.Err() != nil {
		return errors.New("执行节点已有运行中的任务")
	}
	if !canStartJob(job) {
		return errors.New("当前状态无法启动。已部分导入的全量任务需先检查目标表")
	}
	pair, err := m.validate(job.jobSpec)
	if err != nil || pair.Source.address() != job.Source || pair.Target.address() != job.Target {
		return errors.New("数据源配置已变更")
	}
	job.State, job.Error = "starting", ""
	if job.Mode == "full" && job.ReplaceFull {
		job.SnapshotImported = false
		job.ImportAttempted = false
	}
	if !slot.IsZero() {
		job.LastSlot = slot
	}
	if err = m.save(job); err != nil {
		return fmt.Errorf("无法保存任务状态: %w", err)
	}
	ctx, cancel := context.WithCancel(m.ctx)
	m.active, m.workerCancel = job.ID, cancel
	m.activeReadRate.Store(int64(job.ReadMiB) * 1048576)
	m.activeWriteRate.Store(int64(job.WriteMiB) * 1048576)
	m.activeConcurrency = job.WriteConcurrency
	m.wg.Add(1)
	if !slot.IsZero() && job.Schedule.Duration > 0 && job.Mode != "full" {
		job.runUntil = slot.Add(time.Duration(job.Schedule.Duration) * time.Minute)
	}
	go m.runJob(ctx, job, pair)
	return nil
}

func (m *jobRunner) schedules() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case now := <-t.C:
			m.mu.Lock()
			if m.active == "" {
				jobs := make([]managedJob, 0, len(m.jobs))
				for _, j := range m.jobs {
					jobs = append(jobs, j)
				}
				slices.SortFunc(jobs, func(a, b managedJob) int { return a.CreatedAt.Compare(b.CreatedAt) })
				for _, job := range jobs {
					slot := job.Schedule.due(now, job.CreatedAt)
					if canStartJob(job) && !slot.IsZero() && slot.After(job.LastSlot) && m.startJob(job, slot) == nil {
						break
					}
				}
			}
			m.mu.Unlock()
		}
	}
}

func (m *jobRunner) approveAndContinue(w http.ResponseWriter, r *http.Request, job managedJob, p connectionPair) {
	if m.active != "" || job.State != "review" {
		fail(w, 409, "任务未等待审批或执行节点繁忙")
		return
	}
	m.schemaApproval(w, r, job, p, true)
}
