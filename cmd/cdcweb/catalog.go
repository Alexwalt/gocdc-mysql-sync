package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

type dataSource struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Kind string `json:"kind"`
	endpoint
}

type sourceSummary struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Address string `json:"address"`
	User    string `json:"user"`
	TLS     bool   `json:"tls"`
}

func (d dataSource) summary() sourceSummary {
	return sourceSummary{d.ID, d.Name, d.Kind, d.address(), d.User, d.TLS}
}

func (m *jobRunner) loadDataSources() error {
	for _, v := range strings.Split(os.Getenv("CDC_RUNNER_NETWORKS"), ",") {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		p, err := netip.ParsePrefix(v)
		if err != nil {
			return err
		}
		m.networks = append(m.networks, p)
	}
	m.dataSources = map[string]dataSource{}
	if m.store != nil {
		err := m.store.each("data-sources", func(id string, raw []byte) error {
			var item dataSource
			if err := json.Unmarshal(raw, &item); err != nil || item.ID != id {
				return fmt.Errorf("invalid persisted data source %s", id)
			}
			m.dataSources[id] = item
			return nil
		})
		if err != nil {
			return err
		}
	}
	path := filepath.Join(m.root, "data-sources.json")
	raw, err := os.ReadFile(filepath.Join(m.root, "data-sources.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	fileItems := map[string]dataSource{}
	if err := json.Unmarshal(raw, &fileItems); err != nil {
		return err
	}
	if m.store == nil {
		m.dataSources = fileItems
		return nil
	}
	storeIDs := map[string]bool{}
	if err := m.store.each("data-sources", func(id string, _ []byte) error {
		storeIDs[id] = true
		return nil
	}); err != nil {
		return err
	}
	for id, item := range fileItems {
		if storeIDs[id] {
			continue
		}
		if err := m.store.put("data-sources", id, item); err != nil {
			return err
		}
		m.dataSources[id] = item
	}
	_ = os.Rename(path, path+".imported")
	return nil
}

func (m *jobRunner) listDataSources(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := make([]sourceSummary, 0, len(m.dataSources))
	for _, d := range m.dataSources {
		items = append(items, d.summary())
	}
	slices.SortFunc(items, func(a, b sourceSummary) int { return strings.Compare(a.Name, b.Name) })
	respond(w, 200, items)
}

func (m *jobRunner) connectDataSource(w http.ResponseWriter, r *http.Request) {
	var d dataSource
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.DisallowUnknownFields()
	if dec.Decode(&d) != nil || d.Kind != "mysql" || len(strings.TrimSpace(d.Name)) == 0 || len(d.Name) > 150 || d.User == "" || d.Password == "" || d.Port < 1 || d.Port > 65535 {
		fail(w, 400, "请填写名称、MySQL 地址、端口、账号和密码")
		return
	}
	addr, addrErr := netip.ParseAddr(d.Host)
	if addrErr == nil {
		if addr.Zone() != "" || !slices.ContainsFunc(m.networks, func(p netip.Prefix) bool { return p.Contains(addr.Unmap()) }) {
			fail(w, 400, "IP 地址不在部署许可网段内")
			return
		}
		d.Host = addr.Unmap().String()
	} else {
		d.Host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(d.Host), "."))
		allowed := strings.FieldsFunc(os.Getenv("CDC_RUNNER_HOSTS"), func(r rune) bool { return r == ',' || r == ' ' })
		if d.Host == "" || !slices.Contains(allowed, d.Host) || strings.ContainsAny(d.Host, "/:@") {
			fail(w, 400, "请使用部署许可网段内的 IP，或已登记的 RDS 域名")
			return
		}
		respond(w, 201, d.summary())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	db, err := openDB(d.endpoint)
	if err != nil {
		fail(w, 400, "MySQL 连接配置无效")
		return
	}
	defer db.Close()
	if err = db.PingContext(ctx); err != nil {
		fail(w, 409, redact(err.Error(), connectionPair{Source: d.endpoint}))
		return
	}
	if r.URL.Path == "/data-sources/test" {
		respond(w, 200, map[string]bool{"ok": true})
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if d.ID == "" {
		if len(m.dataSources) >= 100 {
			fail(w, 409, "数据源数量已达上限")
			return
		}
		d.ID, err = randomJobID()
		if err != nil {
			fail(w, 500, "无法生成数据源编号")
			return
		}
	} else {
		if _, ok := m.dataSources[d.ID]; !ok {
			fail(w, 404, "数据源不存在")
			return
		}
		for _, job := range m.jobs {
			if job.State != "archived" && (job.SourceID == d.ID || job.TargetID == d.ID) {
				fail(w, 409, "数据源有已登记的任务，请先归档这些任务")
				return
			}
		}
		respond(w, 204, nil)
		return
	}
	old, existed := m.dataSources[d.ID]
	m.dataSources[d.ID] = d
	if m.store != nil {
		if err := m.store.put("data-sources", d.ID, d); err != nil {
			if existed {
				m.dataSources[d.ID] = old
			} else {
				delete(m.dataSources, d.ID)
			}
			fail(w, 500, "无法保存数据源")
			return
		}
	}
	if err := writeJSONAtomically(m.root, "data-sources.json", m.dataSources); err != nil {
		if existed {
			m.dataSources[d.ID] = old
		} else {
			delete(m.dataSources, d.ID)
		}
		fail(w, 500, "无法保存数据源")
		return
	}
	respond(w, 201, d.summary())
}

func (m *jobRunner) deleteDataSource(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.dataSources[id]
	if !ok {
		fail(w, 404, "数据源不存在")
		return
	}
	for _, job := range m.jobs {
		if job.State != "archived" && (job.SourceID == id || job.TargetID == id) {
			fail(w, 409, "数据源有未归档任务，请先归档这些任务")
			return
		}
	}
	old := d
	delete(m.dataSources, id)
	if m.store != nil {
		if err := m.store.delete("data-sources", id); err != nil {
			m.dataSources[id] = old
			fail(w, 500, "无法删除数据源")
			return
		}
	}
	if err := writeJSONAtomically(m.root, "data-sources.json", m.dataSources); err != nil {
		m.dataSources[id] = old
		fail(w, 500, "无法删除数据源")
		return
	}
	respond(w, 204, nil)
}

func (m *jobRunner) catalog(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	d, ok := m.dataSources[r.PathValue("id")]
	m.mu.Unlock()
	if !ok {
		fail(w, 404, "数据源不存在")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	schema := r.URL.Query().Get("schema")
	if schema != "" {
		if !m.allowedSchema(schema) {
			fail(w, 400, "数据库不在部署许可范围内")
			return
		}
		tables, err := connectors["mysql:mysql"].tables(ctx, d.endpoint, schema)
		if err != nil {
			fail(w, 409, redact(err.Error(), connectionPair{Source: d.endpoint}))
			return
		}
		respond(w, 200, tables)
		return
	}
	db, err := openDB(d.endpoint)
	if err != nil {
		fail(w, 409, "无法连接到数据源")
		return
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME LIMIT 2000")
	if err != nil {
		fail(w, 409, redact(err.Error(), connectionPair{Source: d.endpoint}))
		return
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var name string
		if rows.Scan(&name) != nil {
			fail(w, 409, "无法读取数据库清单")
			return
		}
		if m.allowedSchema(name) {
			out = append(out, name)
		}
	}
	if rows.Err() != nil {
		fail(w, 409, "无法读取数据库清单")
		return
	}
	respond(w, 200, out)
}

func (m *jobRunner) allowedSchema(schema string) bool {
	permit := strings.FieldsFunc(os.Getenv("CDC_RUNNER_ALLOWED_SCHEMAS"), func(r rune) bool { return r == ',' || r == ' ' })
	return validSchema(schema) && slices.Contains(permit, schema)
}

func (m *jobRunner) pairFor(spec jobSpec) (connectionPair, error) {
	if spec.SourceID == "" && spec.TargetID == "" {
		p, ok := m.pairs[spec.Pair]
		if !ok {
			return p, errors.New("请选择数据源")
		}
		return p, nil
	}
	src, sok := m.dataSources[spec.SourceID]
	dst, dok := m.dataSources[spec.TargetID]
	if !sok || !dok || src.address() == dst.address() || !m.allowedSchema(spec.Schema) {
		return connectionPair{}, errors.New("请选择不同的数据源，并在许可范围内选择目标库")
	}
	id, err := strconv.ParseUint(envOr("CDC_RUNNER_SERVER_ID", "191830001"), 10, 32)
	meta := envOr("CDC_RUNNER_META_DB", "gocdc_runner_meta")
	if err != nil || id == 0 || !validSchema(meta) || strings.EqualFold(meta, spec.Schema) {
		return connectionPair{}, fmt.Errorf("执行节点的复制 ID 或元数据库配置有误")
	}
	connector := src.Kind + ":" + dst.Kind
	if connectors[connector] == nil {
		return connectionPair{}, errors.New("该数据源组合没有可用的同步连接器")
	}
	return connectionPair{Connector: connector, Source: src.endpoint, Target: dst.endpoint, Schemas: []string{spec.Schema}, ServerID: uint32(id), MetaDB: meta}, nil
}

func (m *jobRunner) checkJob(w http.ResponseWriter, r *http.Request) {
	spec, err := decodeJob(w, r)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	m.mu.Lock()
	pair, err := m.validate(spec)
	m.mu.Unlock()
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	notes, err := pair.driver().preflight(ctx, pair, spec, false)
	if err != nil {
		fail(w, 409, redact(err.Error(), pair))
		return
	}
	respond(w, 200, notes)
}

func (m *jobRunner) listTables(w http.ResponseWriter, r *http.Request) {
	pair, ok := m.pairs[r.URL.Query().Get("pair")]
	schema := r.URL.Query().Get("schema")
	if !ok || !slices.Contains(pair.Schemas, schema) {
		fail(w, 400, "请选择许可的数据源和数据库")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	tables, err := pair.driver().tables(ctx, pair.Source, schema)
	if err != nil {
		fail(w, 409, redact(err.Error(), pair))
		return
	}
	respond(w, 200, tables)
}
