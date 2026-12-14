package testkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	l3ReadyPollInterval = 10 * time.Millisecond
	l3IdlePollInterval  = 5 * time.Millisecond
	l3StopKillTimeout   = 5 * time.Second
	l3RuntimeGrace      = 2 * time.Second
	l3PortInUseRetries  = 5
)

type l3Process struct {
	cmd                 *exec.Cmd
	done                chan struct{}
	stdout              *lockedBuffer
	stderr              *lockedBuffer
	baseURL             string
	address             string
	drainTimeout        time.Duration
	logPath             string
	mu                  sync.Mutex
	waitErr             error
	intentionallyKilled bool
}

var l3Processes = struct {
	sync.Mutex
	byHarness map[*Harness]*l3Process
}{byHarness: map[*Harness]*l3Process{}}

type l3Driver struct{}

func init() { registerTierDriver(TierL3, l3Driver{}) }

func storeL3Process(h *Harness, process *l3Process) {
	l3Processes.Lock()
	l3Processes.byHarness[h] = process
	l3Processes.Unlock()
}

func getL3Process(h *Harness) *l3Process {
	l3Processes.Lock()
	defer l3Processes.Unlock()
	return l3Processes.byHarness[h]
}

func takeL3Process(h *Harness) *l3Process {
	l3Processes.Lock()
	defer l3Processes.Unlock()
	process := l3Processes.byHarness[h]
	delete(l3Processes.byHarness, h)
	return process
}

func (h *Harness) l3Binary() string {
	binary := h.opt.binary
	if binary == "" {
		return BuildBinary(h.t)
	}
	if !filepath.IsAbs(binary) {
		if absolute, err := filepath.Abs(binary); err == nil {
			return absolute
		}
	}
	return binary
}

func (l3Driver) start(h *Harness) error {
	binary := h.l3Binary()
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	releasePortLock, err := l3AcquirePortLock()
	if err != nil {
		return fmt.Errorf("acquiring L3 port lock: %w", err)
	}
	defer releasePortLock()
	for attempt := 0; ; attempt++ {
		if _, err := h.prepareL3Project(ctx, binary); err != nil {
			if attempt < l3PortInUseRetries && strings.Contains(err.Error(), "port-in-use") {
				continue
			}
			return err
		}
		if err := l3StartServe(h, binary); err != nil {
			if attempt < l3PortInUseRetries && strings.Contains(err.Error(), "port-in-use") {
				continue
			}
			return err
		}
		return nil
	}
}

func (l3Driver) stop(h *Harness) error {
	process := takeL3Process(h)
	if process == nil {
		return nil
	}
	return stopL3ProcessDeadline(h, process, l3StopDeadline(process.drainTimeout))
}

func (l3Driver) restart(h *Harness) error {
	old := takeL3Process(h)
	if old != nil {
		if err := stopL3ProcessDeadline(h, old, l3StopDeadline(old.drainTimeout)); err != nil {
			return fmt.Errorf("stopping merge-train serve before restart: %w", err)
		}
	}
	if err := h.closeReadOnlyDB(); err != nil {
		return err
	}
	return l3StartServe(h, h.l3Binary())
}

func (l3Driver) killNow(h *Harness, _ Hook, _ bool) error {
	process := getL3Process(h)
	h.mu.Lock()
	if h.killed {
		done := h.killDone
		h.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			case <-time.After(h.opt.timeout + time.Second):
			}
		}
		h.mu.Lock()
		err := h.killErr
		h.mu.Unlock()
		return err
	}
	h.killed = true
	done := make(chan struct{})
	h.killDone = done
	h.mu.Unlock()

	finish := func() error {
		var err error
		if process != nil {
			process.mu.Lock()
			process.intentionallyKilled = true
			process.mu.Unlock()
			err = l3KillProcess(process, h.opt.timeout)
		}
		h.mu.Lock()
		h.killErr = err
		h.mu.Unlock()
		close(done)
		return err
	}
	return finish()
}

func (l3Driver) baseURL(h *Harness) (string, error) {
	process := getL3Process(h)
	if process == nil || process.baseURL == "" {
		return "", errors.New("L3 serve is not running")
	}
	return process.baseURL, nil
}

func (l3Driver) waitIdle(h *Harness) error {
	process := getL3Process(h)
	if process == nil {
		return errors.New("L3 serve is not running")
	}
	if process.exited() {
		err, _ := process.exitResult()
		return fmt.Errorf("L3 serve exited before WaitIdle: %v\n%s", err, l3FailureDetails(h, process))
	}
	deadline := time.Now().Add(h.opt.timeout)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	targets, err := h.l3ActiveTargets(ctx)
	if err != nil {
		return err
	}
	if len(targets) == 0 {
		if target, configErr := h.l3ConfiguredDefaultTarget(); configErr == nil && target != "" {
			targets = []string{target}
		}
	}
	client, transport := newL3HTTPClient()
	defer transport.CloseIdleConnections()
	for _, target := range targets {
		if err := h.l3SyncTarget(ctx, client, process, target); err != nil {
			return err
		}
	}

	pending, err := h.l3PendingActionCount(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("L3 harness did not become idle within %s: %w\n%s", h.opt.timeout, ctx.Err(), l3FailureDetails(h, process))
		}
		return err
	}
	for pending > 0 {
		if process.exited() {
			exitErr, _ := process.exitResult()
			return fmt.Errorf("L3 serve exited while waiting for idle: %v\n%s", exitErr, l3FailureDetails(h, process))
		}
		if ctx.Err() != nil {
			return fmt.Errorf("L3 harness did not become idle within %s: %d pending actions remain: %w\n%s",
				h.opt.timeout, pending, ctx.Err(), l3FailureDetails(h, process))
		}
		timer := time.NewTimer(l3IdlePollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("L3 harness did not become idle within %s: %d pending actions remain: %w\n%s",
				h.opt.timeout, pending, ctx.Err(), l3FailureDetails(h, process))
		case <-timer.C:
		}
		pending, err = h.l3PendingActionCount(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("L3 harness did not become idle within %s: %w\n%s", h.opt.timeout, ctx.Err(), l3FailureDetails(h, process))
			}
			return err
		}
	}
	if process.exited() {
		exitErr, _ := process.exitResult()
		return fmt.Errorf("L3 serve exited while waiting for idle: %v\n%s", exitErr, l3FailureDetails(h, process))
	}
	return nil
}

func l3StartServe(h *Harness, binary string) error {
	info, err := h.readL3ConfigInfo()
	if err != nil {
		return err
	}
	env, err := h.l3Env()
	if err != nil {
		return err
	}
	command := exec.Command(binary,
		"--project", h.projectDir,
		"--config", l3ConfigPath(h.projectDir),
		"serve",
	)
	command.Dir = h.projectDir
	command.Env = env
	stdout := &lockedBuffer{}
	stderr := &lockedBuffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		return fmt.Errorf("starting merge-train serve: %w", err)
	}
	process := newL3Process(command, stdout, stderr, info)
	if err := waitL3Ready(h, process); err != nil {
		_ = l3KillProcess(process, h.opt.timeout)
		return err
	}
	storeL3Process(h, process)
	return nil
}

func newL3Process(command *exec.Cmd, stdout, stderr *lockedBuffer, info l3ConfigInfo) *l3Process {
	process := &l3Process{
		cmd:          command,
		done:         make(chan struct{}),
		stdout:       stdout,
		stderr:       stderr,
		baseURL:      info.baseURL,
		address:      info.address,
		drainTimeout: info.drainTimeout,
		logPath:      info.logPath,
	}
	go func() {
		err := command.Wait()
		process.mu.Lock()
		process.waitErr = err
		process.mu.Unlock()
		close(process.done)
	}()
	return process
}

func waitL3Ready(h *Harness, process *l3Process) error {
	deadline := time.Now().Add(h.opt.timeout)
	client, transport := newL3HTTPClient()
	defer transport.CloseIdleConnections()
	var lastProbeErr error
	for {
		if exitErr, exited := process.exitResult(); exited {
			return fmt.Errorf("merge-train serve exited before /ready succeeded: %v\n%s", exitErr, l3FailureDetails(h, process))
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("merge-train serve did not become ready within %s: %v\n%s", h.opt.timeout, lastProbeErr, l3FailureDetails(h, process))
		}
		remaining := time.Until(deadline)
		requestTimeout := remaining
		if requestTimeout > 500*time.Millisecond {
			requestTimeout = 500 * time.Millisecond
		}
		requestCtx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		status, body, err := l3HTTPRequest(requestCtx, client, http.MethodGet, process.baseURL+"/ready", nil, "")
		cancel()
		if err != nil {
			lastProbeErr = err
		} else if status == http.StatusOK {
			waitL3RuntimeRecord(h, process, deadline)
			return nil
		} else {
			lastProbeErr = fmt.Errorf("status %d: %s", status, strings.TrimSpace(string(body)))
		}
		if exitErr, exited := process.exitResult(); exited {
			return fmt.Errorf("merge-train serve exited before /ready succeeded: %v\n%s", exitErr, l3FailureDetails(h, process))
		}
		time.Sleep(l3ReadyPollInterval)
	}
}

func waitL3RuntimeRecord(h *Harness, process *l3Process, deadline time.Time) {
	grace := time.Now().Add(l3RuntimeGrace)
	if deadline.Before(grace) {
		grace = deadline
	}
	pid := process.pid()
	for {
		if current, err := readL3RuntimePID(h.projectDir); err == nil && current == pid {
			return
		}
		if _, exited := process.exitResult(); exited {
			return
		}
		if !time.Now().Before(grace) {
			return
		}
		time.Sleep(l3ReadyPollInterval)
	}
}

func newL3HTTPClient() (*http.Client, *http.Transport) {
	transport := &http.Transport{Proxy: nil}
	return &http.Client{Transport: transport}, transport
}

func l3HTTPRequest(ctx context.Context, client *http.Client, method, target string, body io.Reader, contentType string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, data, nil
}

func (h *Harness) l3SyncTarget(ctx context.Context, client *http.Client, process *l3Process, target string) error {
	escaped := url.PathEscape(strings.ReplaceAll(target, "/", "~"))
	endpoint := process.baseURL + "/api/v1/trains/" + escaped + "/sync"
	status, body, err := l3HTTPRequest(ctx, client, http.MethodPost, endpoint, nil, "")
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("train.sync for target %q: %w\n%s", target, ctxErr, l3FailureDetails(h, process))
		}
		return fmt.Errorf("train.sync for target %q: %w\n%s", target, err, l3FailureDetails(h, process))
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return fmt.Errorf("train.sync for target %q failed: status %d, body %s\n%s",
			target, status, string(body), l3FailureDetails(h, process))
	}
	return nil
}

func (h *Harness) l3ActiveTargets(ctx context.Context) ([]string, error) {
	db, err := h.readOnlyDB()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, "SELECT target FROM targets WHERE invalid_at IS NULL ORDER BY target")
	if err != nil {
		return nil, fmt.Errorf("testkit: listing L3 targets: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var targets []string
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			return nil, fmt.Errorf("testkit: scanning L3 target: %w", err)
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("testkit: listing L3 targets: %w", err)
	}
	return targets, nil
}

func (h *Harness) l3PendingActionCount(ctx context.Context) (int, error) {
	db, err := h.readOnlyDB()
	if err != nil {
		return 0, err
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM actions WHERE status = 'pending'").Scan(&count); err != nil {
		return 0, fmt.Errorf("testkit: counting L3 pending actions: %w", err)
	}
	return count, nil
}

func (h *Harness) l3ConfiguredDefaultTarget() (string, error) {
	document, err := readL3ConfigDocument(l3ConfigPath(h.projectDir))
	if err != nil {
		return "", err
	}
	return configStringValue(document, "train.default-target", "main")
}

func (p *l3Process) exited() bool {
	if p == nil || p.done == nil {
		return true
	}
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *l3Process) exitResult() (error, bool) {
	if p == nil {
		return nil, true
	}
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.waitErr, true
	default:
		return nil, false
	}
}

func (p *l3Process) exitCode() int {
	err, exited := p.exitResult()
	if !exited || err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func (p *l3Process) pid() int {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *l3Process) wasKilled() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.intentionallyKilled
}

func l3KillProcess(process *l3Process, timeout time.Duration) error {
	if process == nil || process.exited() {
		return nil
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	if err := process.cmd.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) && !process.exited() {
		return fmt.Errorf("sending SIGKILL to merge-train serve pid %d: %w", process.pid(), err)
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-process.done:
		return nil
	case <-timer.C:
		if process.exited() {
			return nil
		}
		return fmt.Errorf("merge-train serve pid %d did not exit after SIGKILL within %s", process.pid(), timeout)
	}
}

func l3StopDeadline(drainTimeout time.Duration) time.Duration {
	if drainTimeout <= 0 {
		drainTimeout = 40 * time.Second
	}
	return drainTimeout + l3DrainMargin
}

func stopL3ProcessDeadline(h *Harness, process *l3Process, timeout time.Duration) error {
	if process == nil {
		return nil
	}
	if timeout <= 0 {
		timeout = l3StopDeadline(process.drainTimeout)
	}
	if process.exited() {
		if process.wasKilled() || process.exitCode() == 0 {
			return nil
		}
		return l3ExitFailure(h, process, "merge-train serve exited before stop")
	}
	if err := process.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) && !process.exited() {
		return fmt.Errorf("sending SIGTERM to merge-train serve pid %d: %w\n%s", process.pid(), err, l3FailureDetails(h, process))
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-process.done:
		if process.wasKilled() || process.exitCode() == 0 {
			return nil
		}
		return l3ExitFailure(h, process, "merge-train serve exited after SIGTERM")
	case <-timer.C:
		_ = l3KillProcess(process, l3StopKillTimeout)
		return fmt.Errorf("merge-train serve did not exit within %s after SIGTERM (drain-timeout %s, pid %d): exit code %d\n%s",
			timeout, process.drainTimeout, process.pid(), process.exitCode(), l3FailureDetails(h, process))
	}
}

func l3ExitFailure(h *Harness, process *l3Process, reason string) error {
	return fmt.Errorf("%s: exit code %d\n%s", reason, process.exitCode(), l3FailureDetails(h, process))
}

func l3FailureDetails(h *Harness, process *l3Process) string {
	var b strings.Builder
	b.WriteString("== L3 serve diagnostics ==\n")
	if process != nil {
		fmt.Fprintf(&b, "pid: %d\n", process.pid())
		fmt.Fprintf(&b, "address: %s\n", process.address)
		fmt.Fprintf(&b, "drain-timeout: %s\n", process.drainTimeout)
		if h != nil {
			fmt.Fprintf(&b, "project: %s\nruntime: %s\n", h.projectDir, l3RuntimeRecordPath(h.projectDir))
		}
		fmt.Fprintf(&b, "stdout tail:\n%s\n", l3BufferTail(process.stdout, 4096))
		fmt.Fprintf(&b, "stderr tail:\n%s\n", l3BufferTail(process.stderr, 4096))
		fmt.Fprintf(&b, "daemon log tail (%s):\n%s\n", process.logPath, l3TailFile(process.logPath, 8192))
	}
	if h != nil {
		b.WriteString(h.diagnostics())
	}
	return b.String()
}

func l3BufferTail(buffer *lockedBuffer, maxBytes int) string {
	if buffer == nil {
		return ""
	}
	return l3TailText(buffer.String(), maxBytes)
}

func l3TailText(text string, maxBytes int) string {
	if maxBytes <= 0 || len(text) <= maxBytes {
		return strings.TrimRight(text, "\n")
	}
	return strings.TrimRight(text[len(text)-maxBytes:], "\n")
}

func l3TailFile(path string, maxBytes int64) string {
	if path == "" {
		return "(no log file)"
	}
	file, err := os.Open(path)
	if err != nil {
		return fmt.Sprintf("unavailable: %v", err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return fmt.Sprintf("unavailable: %v", err)
	}
	offset := int64(0)
	if info.Size() > maxBytes {
		offset = info.Size() - maxBytes
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return fmt.Sprintf("unavailable: %v", err)
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return fmt.Sprintf("unavailable: %v", err)
	}
	return strings.TrimRight(string(data), "\n")
}
