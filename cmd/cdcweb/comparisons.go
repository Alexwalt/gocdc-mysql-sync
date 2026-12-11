package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type comparisonRun struct {
	Summary    *comparisonSummary `json:"summary,omitempty"`
	ID         string             `json:"id"`
	Name       string             `json:"name"`
	Kind       string             `json:"kind"`
	Schema     string             `json:"schema"`
	Source     string             `json:"source"`
	Target     string             `json:"target"`
	State      string             `json:"state"`
	CreatedAt  time.Time          `json:"created_at"`
	FinishedAt *time.Time         `json:"finished_at,omitempty"`
	Error      string             `json:"error,omitempty"`
}

func (m *jobRunner) reportsDirectory() string {
	return filepath.Join(m.root, "comparisons")
}

func (m *jobRunner) loadComparisons() error {
	dir := m.reportsDirectory()
	m.comparisons = map[string]comparisonRun{}
	if m.store != nil {
		err := m.store.each("comparison-runs", func(id string, raw []byte) error {
			var run comparisonRun
			if err := json.Unmarshal(raw, &run); err != nil || run.ID != id {
				return errors.New("invalid comparison state")
			}
			if run.State == "running" {
				run.State = "interrupted"
				run.Error = "执行节点已重启，请发起新的对比"
				if err := m.store.put("comparison-runs", id, run); err != nil {
					return err
				}
			}
			if run.State == "completed" && run.Summary == nil {
				if rows, err := m.readLegacyComparisonRows(dir, id); err == nil {
					run.Summary = summarizeComparison(run.Kind, rows)
					if err = m.store.put("comparison-runs", id, run); err != nil {
						return err
					}
				}
			}
			if run.State == "completed" {
				var stored []comparisonRow
				found, err := m.store.get("comparison-rows", id, &stored)
				if err != nil {
					return err
				}
				if !found {
					stored, err = m.readLegacyComparisonRows(dir, id)
					if err == nil {
						if err = m.store.put("comparison-rows", id, stored); err != nil {
							return err
						}
					} else if !errors.Is(err, os.ErrNotExist) {
						return err
					}
				}
				if run.Kind == "schema" && len(stored) != 0 {
					normalizeSchemaComparisons(stored)
					run.Summary = summarizeComparison(run.Kind, stored)
				}
			}
			m.comparisons[id] = run
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	items, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, item := range items {
		id := strings.TrimSuffix(item.Name(), ".run.json")
		if !managedJobsID.MatchString(id) || item.Name() != id+".run.json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, item.Name()))
		if err != nil {
			return err
		}
		var run comparisonRun
		if err = json.Unmarshal(raw, &run); err != nil || run.ID != id {
			return errors.New("invalid comparison state")
		}
		if run.State == "running" {
			run.State = "interrupted"
			run.Error = "执行节点已重启，请发起新的对比"
			if err := m.saveComparisonRun(run); err != nil {
				return err
			}
		}
		if run.State == "completed" && run.Summary == nil {
			if rows, err := m.readComparisonRows(id); err == nil {
				run.Summary = summarizeComparison(run.Kind, rows)
				if err = m.saveComparisonRun(run); err != nil {
					return err
				}
			}
		}
		if _, exists := m.comparisons[id]; !exists {
			m.comparisons[id] = run
			if err := m.saveComparisonRun(run); err != nil {
				return err
			}
		}
	}
	if m.store != nil {
		_ = os.Rename(dir, dir+".imported")
	}
	return nil
}

func (m *jobRunner) saveComparisonRun(run comparisonRun) error {
	if m.store != nil {
		return m.store.put("comparison-runs", run.ID, run)
	}
	return writeJSONAtomically(m.reportsDirectory(), run.ID+".run.json", run)
}

func (m *jobRunner) saveComparisonRows(id string, rows []comparisonRow) error {
	if m.store != nil {
		return m.store.put("comparison-rows", id, rows)
	}
	return writeJSONAtomically(m.reportsDirectory(), id+".rows.json", rows)
}

func (m *jobRunner) readLegacyComparisonRows(dir, id string) ([]comparisonRow, error) {
	f, err := os.Open(filepath.Join(dir, id+".rows.json"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rows []comparisonRow
	err = json.NewDecoder(io.LimitReader(f, 16<<20)).Decode(&rows)
	return rows, err
}

func (m *jobRunner) comparisonUpload(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Kind string  `json:"kind"`
		Spec jobSpec `json:"spec"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768))
	d.DisallowUnknownFields()
	if d.Decode(&request) != nil || (request.Kind != "schema" && request.Kind != "data") {
		fail(w, 400, "对比配置有误")
		return
	}
	request.Spec.Mode = "full"
	request.Spec.ReplaceFull = false
	request.Spec.Schedule = taskSchedule{Mode: "manual"}
	if request.Spec.WriteConcurrency == 0 {
		request.Spec.WriteConcurrency = 1
	}
	if request.Spec.CompareChunk < 0 || request.Spec.CompareChunk > 100000 || request.Spec.CompareDelayMS < 0 || request.Spec.CompareDelayMS > 1000 {
		fail(w, 400, "分桶宽度最大 100000，查询间隔最大 1000 毫秒")
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != "" || m.ctx.Err() != nil {
		fail(w, 409, "执行节点繁忙，请先停止增量或等待全量完成")
		return
	}
	if len(m.comparisons) >= 200 {
		fail(w, 409, "对比报告数量已达执行节点上限")
		return
	}
	pair, err := m.validate(request.Spec)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	id, err := randomJobID()
	if err != nil {
		fail(w, 500, "无法生成对比任务编号")
		return
	}
	run := comparisonRun{ID: id, Name: request.Spec.Name, Schema: request.Spec.Schema, Kind: request.Kind, Source: pair.Source.address(), Target: pair.Target.address(), State: "running", CreatedAt: time.Now()}
	if err := m.saveComparisonRun(run); err != nil {
		fail(w, 500, "无法保存对比任务")
		return
	}
	m.comparisons[id] = run
	m.active = "comparison"
	m.wg.Add(1)
	go m.runComparison(run, pair, request.Spec)
	respond(w, 202, run)
}

func (m *jobRunner) runComparison(run comparisonRun, pair connectionPair, spec jobSpec) {
	defer m.wg.Done()
	ctx, cancel := context.WithTimeout(m.ctx, 30*time.Minute)
	defer cancel()
	rows, err := pair.driver().compare(ctx, pair, spec, run.Kind)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && run.Kind == "schema" {
		normalizeSchemaComparisons(rows)
	}
	if err == nil {
		err = m.saveComparisonRows(run.ID, rows)
	}
	if err == nil {
		run.Summary = summarizeComparison(run.Kind, rows)
	}
	run.State = "completed"
	finished := time.Now()
	run.FinishedAt = &finished
	if err != nil {
		run.State = "failed"
		run.Error = redact(err.Error(), pair)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.active = ""
	if err := m.saveComparisonRun(run); err != nil {
		run.State = "failed"
		run.Error = "无法持久化对比状态"
	}
	m.comparisons[run.ID] = run
	m.notifier.comparison(run)
}

func (m *jobRunner) comparisonsAPI(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	out := make([]comparisonRun, 0, len(m.comparisons))
	for _, run := range m.comparisons {
		out = append(out, run)
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b comparisonRun) int { return b.CreatedAt.Compare(a.CreatedAt) })
	respond(w, 200, out)
}

func (m *jobRunner) comparisonDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	run, ok := m.comparisons[id]
	m.mu.Unlock()
	if !ok {
		fail(w, 404, "对比任务不存在")
		return
	}
	resp := struct {
		comparisonRun
		Rows []comparisonRow `json:"rows,omitempty"`
	}{comparisonRun: run}
	if run.State == "completed" {
		rows, err := m.readComparisonRows(id)
		if err != nil {
			fail(w, 500, "无法读取对比报告")
			return
		}
		if run.Kind == "schema" {
			normalizeSchemaComparisons(rows)
			resp.Summary = summarizeComparison(run.Kind, rows)
		}
		for i := range rows {
			row := &rows[i]
			if !row.Equal && (row.TargetMissing || (!row.Error && row.Source != "" && row.Target != "")) {
				row.Reasons = comparisonReasons(run.Kind, *row, 12)
			}
			if run.Kind == "schema" && !row.Equal {
				row.Change = suggestSchemaChange(run.Schema, *row)
			}
		}
		resp.Rows = rows
	}
	respond(w, 200, resp)
}

func (m *jobRunner) readComparisonRows(id string) ([]comparisonRow, error) {
	if m.store != nil {
		var rows []comparisonRow
		found, err := m.store.get("comparison-rows", id, &rows)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, os.ErrNotExist
		}
		return rows, nil
	}
	f, err := os.Open(filepath.Join(m.reportsDirectory(), id+".rows.json"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rows []comparisonRow
	err = json.NewDecoder(io.LimitReader(f, 16<<20)).Decode(&rows)
	return rows, err
}
