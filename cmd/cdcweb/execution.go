package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

var errWindowClosed = errors.New("scheduled replication window ended")

var dumpPosition = regexp.MustCompile(`(?:SOURCE|MASTER)_LOG_FILE='([^']+)',[ ]*(?:SOURCE|MASTER)_LOG_POS=([0-9]+)`)

func readJobCheckpoint(dir string) *checkpoint {
	raw, err := os.ReadFile(filepath.Join(dir, "progress.json"))
	var p checkpoint
	if err != nil || json.Unmarshal(raw, &p) != nil || !binlogName.MatchString(p.File) || p.Position < 4 {
		return nil
	}
	return &p
}

func (m *jobRunner) transition(job *managedJob, state, phase string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	job.State, job.Phase = state, phase
	current := m.jobs[job.ID]
	saved := *job
	saved.ReadMiB, saved.WriteMiB, saved.WriteConcurrency = current.ReadMiB, current.WriteMiB, current.WriteConcurrency
	return m.save(saved)
}

func (m *jobRunner) runJob(ctx context.Context, job managedJob, pair connectionPair) {
	defer m.wg.Done()
	err := pair.driver().replicate(ctx, m, job, pair)
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.jobs[job.ID]
	switch {
	case errors.Is(err, errSchemaReview):
	case ctx.Err() != nil || errors.Is(err, errWindowClosed):
		current.State = "stopped"
	case err != nil:
		current.State = "failed"
		current.Error = redact(err.Error(), pair)
	case current.Mode == "full":
		current.State, current.Phase = "completed", "done"
	default:
		current.State = "failed"
		current.Error = "增量进程已退出，请检查日志和位点"
	}
	if saveErr := m.save(current); saveErr != nil {
		fmt.Fprintf(os.Stderr, "task %s: could not persist completion: %v\n", job.ID, saveErr)
	} else if current.State == "completed" {
		m.notifier.replication(current, "全量复制完成")
	} else if current.State == "failed" {
		m.notifier.replication(current, "复制执行失败")
	} else if errors.Is(err, errWindowClosed) {
		current.Checkpoint = readJobCheckpoint(filepath.Join(m.root, current.ID))
		m.notifier.replication(current, "增量同步窗口结束")
	}
	m.workerCancel()
	m.active, m.workerCancel = "", nil
}

func (c mysqlConnector) replicate(ctx context.Context, m *jobRunner, job managedJob, p connectionPair) error {
	dir := filepath.Join(m.root, job.ID)
	logFile := &lumberjack.Logger{Filename: filepath.Join(dir, "run.log"), MaxSize: 4, MaxBackups: 2}
	defer logFile.Close()
	log := &secretWriter{target: logFile, pair: p}
	fmt.Fprintf(log, "\n%s 任务启动\n", time.Now().Format(time.RFC3339))
	checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	_, err := c.preflight(checkCtx, p, job.jobSpec, job.SnapshotImported)
	cancel()
	if err != nil {
		return err
	}
	if job.Mode != "full" && (job.Mode == "incremental" || job.SnapshotImported) {
		if err := m.checkSchemaReview(ctx, job, p); err != nil {
			return err
		}
	}
	if job.Mode != "incremental" && !job.SnapshotImported {
		limitGiB, err := strconv.ParseInt(envOr("CDC_RUNNER_SNAPSHOT_MAX_GIB", "8"), 10, 64)
		if err != nil || limitGiB < 1 || limitGiB > 1024 {
			return errors.New("快照空间上限应配置为 1–1024 GiB")
		}
		byteLimit := limitGiB << 30
		m.transferBytes.Store(0)
		m.transferTotal.Store(0)
		if err := m.transition(&job, "running", "exporting"); err != nil {
			return err
		}
		path := filepath.Join(dir, "snapshot.sql")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
		if err != nil {
			return err
		}
		defer os.Remove(path)
		out := &pacedWriter{ctx: ctx, target: f, liveRate: &m.activeReadRate, remaining: byteLimit, meter: &m.transferBytes}
		err = exportMySQLSnapshot(ctx, p.Source, job.jobSpec, out, log)
		closeErr := f.Close()
		if err != nil {
			return fmt.Errorf("导出失败，请查看执行日志: %w", err)
		}
		if closeErr != nil {
			return closeErr
		}
		job.SnapshotBytes = m.transferBytes.Load()
		if job.Mode == "full-incremental" {
			job.Checkpoint, err = extractDumpPosition(path)
			if err != nil {
				return err
			}
		}
		// Verify the destination again after export. The import never includes DROP.
		checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, err = c.preflight(checkCtx, p, job.jobSpec, false)
		cancel()
		if err != nil {
			return err
		}
		targetSchema := job.Schema
		if job.ReplaceFull {
			targetSchema, err = createRefreshStage(ctx, p, job)
			if err != nil {
				return err
			}
			fmt.Fprintf(log, "正在导入暂存库 %s\n", targetSchema)
		} else {
			job.ImportAttempted = true
		}
		if err := m.transition(&job, "running", "importing"); err != nil {
			return err
		}
		input, err := os.Open(path)
		if err != nil {
			return err
		}
		defer input.Close()
		importer := mysqlCommand(ctx, "mysql", p.Target, "--binary-mode", "--", targetSchema)
		m.transferBytes.Store(0)
		m.transferTotal.Store(job.SnapshotBytes)
		reader, writer := io.Pipe()
		defer reader.Close()
		importer.Stdin = reader
		go func() {
			out := &pacedWriter{ctx: ctx, target: writer, liveRate: &m.activeWriteRate, remaining: byteLimit, meter: &m.transferBytes}
			_, err := io.Copy(out, input)
			_ = writer.CloseWithError(err)
		}()
		importer.Stderr = log
		if err := importer.Run(); err != nil {
			return fmt.Errorf("导入未完成，目标可能已写入部分数据，请查看日志: %w", err)
		}
		if job.ReplaceFull {
			job.ImportAttempted = true
			if err := m.transition(&job, "running", "swapping"); err != nil {
				return err
			}
			if err := swapRefreshTables(ctx, p, job, targetSchema); err != nil {
				return err
			}
			cleanupRefreshStage(p, targetSchema)
		}
		job.SnapshotImported = true
		if err := m.transition(&job, "running", "snapshot-ready"); err != nil {
			return err
		}
		if job.Mode == "full-incremental" {
			m.notifier.replication(job, "全量阶段完成")
		}
	}
	if job.Mode == "full" {
		return nil
	}
	file, pos := job.File, job.Position
	if job.Checkpoint != nil {
		file, pos = job.Checkpoint.File, job.Checkpoint.Position
	}
	if saved := readJobCheckpoint(dir); saved != nil {
		file, pos = saved.File, saved.Position
	}
	if !binlogName.MatchString(file) || pos < 4 {
		return errors.New("缺少有效的增量位点")
	}
	src, err := openDB(p.Source)
	if err != nil {
		return err
	}
	checkCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
	err = checkBinlog(checkCtx, src, file, pos)
	cancel()
	src.Close()
	if err != nil {
		return err
	}
	if err := m.transition(&job, "running", "incremental"); err != nil {
		return err
	}
	runCtx := ctx
	if !job.runUntil.IsZero() {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithDeadline(ctx, job.runUntil)
		defer cancel()
	}
	cmd := exec.CommandContext(runCtx, envOr("CDC_SYNC_BINARY", "/app/cdc-sync"))
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 15 * time.Second
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "TZ=Asia/Shanghai"},
		"SRC_TLS="+strconv.FormatBool(p.Source.TLS), "DST_TLS="+strconv.FormatBool(p.Target.TLS),
		"SRC_HOST="+p.Source.Host, "SRC_PORT="+strconv.Itoa(p.Source.Port), "SRC_USER="+p.Source.User, "SRC_PASSWORD="+p.Source.Password,
		"DST_HOST="+p.Target.Host, "DST_PORT="+strconv.Itoa(p.Target.Port), "DST_USER="+p.Target.User, "DST_PASSWORD="+p.Target.Password,
		"CDC_TASK_ID="+job.ID, "CDC_SERVER_ID="+strconv.FormatUint(uint64(p.ServerID), 10), "CDC_META_DB="+p.MetaDB,
		"CDC_SCHEMAS="+job.Schema, "CDC_TABLES="+strings.Join(job.Tables, ","),
		"CDC_START_FILE="+file, "CDC_START_POS="+strconv.FormatInt(pos, 10), "CDC_START_FORCE=0",
		"CDC_OUT_DIR="+dir, "CDC_SPOOL_DIR="+filepath.Join(dir, "spool"), "CDC_SKIP_DDL="+strconv.FormatBool(!job.DDLReview),
		"CDC_CTL_PORT="+managedControlPort, "CDC_CTL_TOKEN="+m.token, "CDC_METRICS_PORT=0",
		"CDC_MAX_OPEN_CONNS="+strconv.Itoa(job.WriteConcurrency+4), "CDC_APPLY_CONCURRENCY="+strconv.Itoa(job.WriteConcurrency),
	)
	if job.DDLReview {
		cmd.Env = append(cmd.Env, "CDC_DDL_REVIEW_DIR="+dir)
	}
	cmd.Stdout, cmd.Stderr = log, log
	err = cmd.Run()
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return errWindowClosed
	}
	if ctx.Err() == nil && job.DDLReview {
		if pending := loadPendingDDL(dir); pending != nil {
			if transitionErr := m.transition(&job, "review", "schema"); transitionErr != nil {
				return transitionErr
			}
			return errSchemaReview
		}
	}
	return err
}

func exportMySQLSnapshot(ctx context.Context, source endpoint, job jobSpec, out, log io.Writer) error {
	checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	precise, err := needsPreciseSnapshot(checkCtx, source, job)
	cancel()
	if err != nil {
		return fmt.Errorf("检查源端浮点列: %w", err)
	}
	if precise {
		fmt.Fprintln(log, "快照包含浮点列，使用二进制协议保留原值")
		return writePreciseSnapshot(ctx, source, job, out)
	}
	args := []string{"--single-transaction", "--quick", "--skip-lock-tables", "--skip-add-drop-table", "--skip-triggers", "--no-tablespaces", "--set-gtid-purged=OFF", "--hex-blob"}
	if job.Mode == "full-incremental" {
		args = append(args, "--source-data=2")
	}
	args = append(append(args, job.Schema), job.Tables...)
	dump := mysqlCommand(ctx, "mysqldump", source, args...)
	dump.Stdout = out
	dump.Stderr = log
	return dump.Run()
}

func mysqlCommand(ctx context.Context, name string, e endpoint, args ...string) *exec.Cmd {
	flags := []string{"--no-defaults", "--protocol=TCP", "--host=" + e.Host, "--port=" + strconv.Itoa(e.Port), "--user=" + e.User, "--default-character-set=utf8mb4"}
	if e.TLS {
		flags = append(flags, "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca=/etc/ssl/certs/ca-certificates.crt")
	}
	if name == "mysql" {
		flags = append(flags, "--connect-timeout=5")
	}
	cmd := exec.CommandContext(ctx, name, append(flags, args...)...)
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+e.Password)
	return cmd
}

type secretWriter struct {
	target io.Writer
	pair   connectionPair
}

func (w *secretWriter) Write(p []byte) (int, error) {
	_, err := io.WriteString(w.target, redact(string(p), w.pair))
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

type pacedWriter struct {
	ctx             context.Context
	target          io.Writer
	rate, remaining int64
	liveRate        *atomic.Int64
	next            time.Time
	meter           *atomic.Int64
}

func (w *pacedWriter) Write(data []byte) (int, error) {
	if int64(len(data)) > w.remaining {
		return 0, errors.New("全量快照超过节点配置的文件大小限制")
	}
	rate := w.rate
	if w.liveRate != nil {
		rate = w.liveRate.Load()
	}
	if rate > 0 {
		now := time.Now()
		if w.next.Before(now) {
			w.next = now
		}
		w.next = w.next.Add(time.Duration(int64(len(data)) * int64(time.Second) / rate))
		t := time.NewTimer(time.Until(w.next))
		defer t.Stop()
		select {
		case <-w.ctx.Done():
			return 0, w.ctx.Err()
		case <-t.C:
		}
	} else {
		w.next = time.Time{}
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.target.Write(data)
	w.remaining -= int64(n)
	if w.meter != nil {
		w.meter.Add(int64(n))
	}
	return n, err
}

func extractDumpPosition(path string) (*checkpoint, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(io.LimitReader(f, 256<<10))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "-- CHANGE ") {
			continue
		}
		match := dumpPosition.FindStringSubmatch(line)
		if len(match) != 3 || !binlogName.MatchString(match[1]) {
			continue
		}
		pos, err := strconv.ParseInt(match[2], 10, 64)
		if err == nil && pos >= 4 {
			return &checkpoint{File: match[1], Position: pos}, nil
		}
	}
	return nil, errors.New("快照没有记录可用的 Binlog 位点")
}
