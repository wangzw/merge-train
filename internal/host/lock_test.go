package host

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestLockAcquireWritesInitialRecord checks the initial holder record fields, trailing newline and lock file creation.
func TestLockAcquireWritesInitialRecord(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	holder := lockHolder{
		PID:       4242,
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
	}
	handle, err := acquireLock(paths, holder)
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	t.Cleanup(func() { _ = handle.release() })

	data, err := os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock file: %v", err)
	}
	if !bytes.HasSuffix(data, []byte("\n")) {
		t.Fatalf("lock file does not end with newline: %q", string(data))
	}
	var got lockHolder
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal lock holder: %v", err)
	}
	if got != holder {
		t.Fatalf("lock holder = %+v, want %+v", got, holder)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal lock holder object: %v", err)
	}
	wantKeys := []string{"pid", "project", "started_at", "version"}
	gotKeys := make([]string, 0, len(raw))
	for key := range raw {
		gotKeys = append(gotKeys, key)
	}
	if len(raw) != len(wantKeys) {
		t.Fatalf("initial lock record keys = %v, want %v", gotKeys, wantKeys)
	}
	for _, key := range wantKeys {
		if _, ok := raw[key]; !ok {
			t.Fatalf("initial lock record missing key %q in %v", key, gotKeys)
		}
	}
	if entries := pathsReadDirNames(t, paths.Dir); !reflect.DeepEqual(entries, []string{"daemon.lock"}) {
		t.Fatalf("runtime dir entries = %v, want [daemon.lock]", entries)
	}
}

// TestLockConflictReportsHolderAndLeavesFilesUnchanged checks second acquire reporting, file immutability and reacquisition.
func TestLockConflictReportsHolderAndLeavesFilesUnchanged(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := os.WriteFile(paths.Config, []byte("host:\n  daemon: none\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	initial := lockHolder{
		PID:       4242,
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
	}
	first, err := acquireLock(paths, initial)
	if err != nil {
		t.Fatalf("first acquireLock: %v", err)
	}
	t.Cleanup(func() { _ = first.release() })

	if err := first.update(lockHolder{
		Address: "127.0.0.1:41731",
		Config:  paths.Config,
	}); err != nil {
		t.Fatalf("update lock holder: %v", err)
	}
	lockBefore, err := os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock before conflict: %v", err)
	}
	configBefore, err := os.ReadFile(paths.Config)
	if err != nil {
		t.Fatalf("read config before conflict: %v", err)
	}
	entriesBefore := pathsReadDirNames(t, paths.Dir)

	second, err := acquireLock(paths, lockHolder{
		PID:       5252,
		Project:   root,
		StartedAt: "2026-12-14T10:01:00Z",
		Version:   "0.1.0",
	})
	if err == nil {
		_ = second.release()
		t.Fatal("second acquireLock succeeded while lock is held")
	}
	if second != nil {
		t.Fatalf("second acquireLock returned handle %+v with error %v, want nil handle", second, err)
	}
	if !strings.HasPrefix(err.Error(), "lock-held: ") {
		t.Fatalf("error = %q, want lock-held prefix", err.Error())
	}
	for _, fragment := range []string{
		"pid", "4242",
		"started_at", "2026-12-14T10:00:00Z",
		"address", "127.0.0.1:41731",
	} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("error = %q, want fragment %q", err.Error(), fragment)
		}
	}
	var identified interface{ identifier() string }
	if !errors.As(err, &identified) || identified.identifier() != "lock-held" {
		t.Fatalf("error identifier = %v, want lock-held", identified)
	}

	lockAfter, err := os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock after conflict: %v", err)
	}
	if !bytes.Equal(lockAfter, lockBefore) {
		t.Fatalf("lock file changed on conflict:\nbefore %q\nafter  %q", string(lockBefore), string(lockAfter))
	}
	configAfter, err := os.ReadFile(paths.Config)
	if err != nil {
		t.Fatalf("read config after conflict: %v", err)
	}
	if !bytes.Equal(configAfter, configBefore) {
		t.Fatalf("config changed on conflict: before %q, after %q", string(configBefore), string(configAfter))
	}
	entriesAfter := pathsReadDirNames(t, paths.Dir)
	if !reflect.DeepEqual(entriesAfter, entriesBefore) {
		t.Fatalf("runtime dir entries changed on conflict: before %v, after %v", entriesBefore, entriesAfter)
	}

	if err := first.release(); err != nil {
		t.Fatalf("release first lock: %v", err)
	}
	third, err := acquireLock(paths, lockHolder{
		PID:       6363,
		Project:   root,
		StartedAt: "2026-12-14T10:02:00Z",
		Version:   "0.1.0",
	})
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	t.Cleanup(func() { _ = third.release() })

	data, err := os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock after reacquire: %v", err)
	}
	var got lockHolder
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal reacquired holder: %v", err)
	}
	if got.PID != 6363 || got.StartedAt != "2026-12-14T10:02:00Z" {
		t.Fatalf("reacquired holder = %+v, want pid 6363 started at 10:02", got)
	}
}

// TestLockUpdatePreservesInodeAndFields checks in-place holder updates keep the inode, keep the lock and write all fields.
func TestLockUpdatePreservesInodeAndFields(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	initial := lockHolder{
		PID:       4242,
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
	}
	handle, err := acquireLock(paths, initial)
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	t.Cleanup(func() { _ = handle.release() })

	inodeBefore := lockInode(t, paths.Lock)
	statBefore, err := os.Stat(paths.Lock)
	if err != nil {
		t.Fatalf("stat lock before update: %v", err)
	}

	longConfig := strings.Repeat("long-config-path-", 20)
	if err := handle.update(lockHolder{
		Address: "127.0.0.1:41731",
		Config:  longConfig,
	}); err != nil {
		t.Fatalf("update lock holder: %v", err)
	}

	statAfter, err := os.Stat(paths.Lock)
	if err != nil {
		t.Fatalf("stat lock after update: %v", err)
	}
	if inodeAfter := lockInode(t, paths.Lock); inodeAfter != inodeBefore {
		t.Fatalf("lock inode changed on update: before %d, after %d", inodeBefore, inodeAfter)
	}
	if !os.SameFile(statBefore, statAfter) {
		t.Fatal("lock file identity changed on update")
	}

	want := initial
	want.Address = "127.0.0.1:41731"
	want.Config = longConfig
	data, err := os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock after update: %v", err)
	}
	if !bytes.HasSuffix(data, []byte("\n")) {
		t.Fatalf("updated lock file does not end with newline: %q", string(data))
	}
	var got lockHolder
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal updated holder: %v", err)
	}
	if got != want {
		t.Fatalf("updated holder = %+v, want %+v", got, want)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal updated holder object: %v", err)
	}
	for _, key := range []string{"pid", "project", "started_at", "version", "address", "config"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("updated lock record missing key %q in %v", key, raw)
		}
	}
	if len(raw) != 6 {
		t.Fatalf("updated lock record has %d keys, want 6", len(raw))
	}

	_, err = acquireLock(paths, lockHolder{
		PID:       9999,
		Project:   root,
		StartedAt: "2026-12-14T10:05:00Z",
		Version:   "0.1.0",
	})
	if err == nil || !strings.Contains(err.Error(), "127.0.0.1:41731") {
		t.Fatalf("second acquire after update err = %v, want lock-held with updated address", err)
	}

	want.Address = "127.0.0.1:41732"
	want.Config = "short.yaml"
	if err := handle.update(lockHolder{
		Address: want.Address,
		Config:  want.Config,
	}); err != nil {
		t.Fatalf("second update lock holder: %v", err)
	}
	if inodeAfter := lockInode(t, paths.Lock); inodeAfter != inodeBefore {
		t.Fatalf("lock inode changed on second update: before %d, after %d", inodeBefore, inodeAfter)
	}
	data, err = os.ReadFile(paths.Lock)
	if err != nil {
		t.Fatalf("read lock after second update: %v", err)
	}
	got = lockHolder{}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal second updated holder: %v", err)
	}
	if got != want {
		t.Fatalf("second updated holder = %+v, want %+v", got, want)
	}
}

// TestLockCrossProcess checks that a lock held by another process reports lock-held and blocks until release.
func TestLockCrossProcess(t *testing.T) {
	fakeEnv := hostTestPoisonEnvironment(t)
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestLockHelperProcess$")
	cmd.Dir = root
	cmd.Env = hostTestIsolatedEnv(t, map[string]string{
		"MERGE_TRAIN_LOCK_HELPER": "1",
		"MERGE_TRAIN_LOCK_ROOT":   root,
		"MERGE_TRAIN_LOCK_CONFIG": paths.Config,
	})
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}

	done := make(chan struct{})
	var waitErr error
	var waitOnce sync.Once
	wait := func() error {
		waitOnce.Do(func() {
			waitErr = cmd.Wait()
			close(done)
		})
		<-done
		return waitErr
	}
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = wait()
	})

	marker := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		envLine := ""
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "lock-env ") {
				envLine = strings.TrimPrefix(line, "lock-env ")
				continue
			}
			if strings.HasPrefix(line, "lock-acquired ") {
				marker <- envLine + "\n" + line
				return
			}
		}
		marker <- ""
	}()
	var acquired string
	select {
	case acquired = <-marker:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatal("helper process did not acquire lock in time")
	}
	if acquired == "" {
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatalf("helper process exited without acquiring lock; stderr: %s", stderr.String())
	}
	parts := strings.SplitN(acquired, "\n", 2)
	if len(parts) != 2 {
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatalf("helper marker = %q, want environment record and lock-acquired line", acquired)
	}
	var childEnv map[string]string
	if err := json.Unmarshal([]byte(parts[0]), &childEnv); err != nil {
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatalf("decoding helper environment %q: %v", parts[0], err)
	}
	for key, fakeValue := range fakeEnv {
		if got := childEnv[key]; got == fakeValue {
			t.Errorf("helper %s = %q, want isolated value", key, got)
		} else if key != "MERGE_TRAIN_CONFIG" && got == "" {
			t.Errorf("helper %s is empty, want isolated value", key)
		}
	}
	acquired = parts[1]
	pidText := strings.TrimPrefix(acquired, "lock-acquired ")

	_, err = acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:02:00Z",
		Version:   "0.1.0",
	})
	if err == nil {
		t.Fatal("acquireLock succeeded while helper process held lock")
	}
	if !strings.HasPrefix(err.Error(), "lock-held: ") {
		t.Fatalf("cross-process error = %q, want lock-held prefix", err.Error())
	}
	if _, parseErr := strconv.Atoi(pidText); parseErr != nil {
		t.Fatalf("helper marker %q has no pid: %v", acquired, parseErr)
	}
	for _, fragment := range []string{"pid", pidText, "started_at", "2026-12-14T10:00:00Z", "address", "127.0.0.1:41731"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("cross-process error = %q, want fragment %q", err.Error(), fragment)
		}
	}

	if err := stdin.Close(); err != nil {
		t.Fatalf("close helper stdin: %v", err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- wait() }()
	select {
	case err := <-waitCh:
		if err != nil {
			t.Fatalf("helper process failed: %v; stderr: %s", err, stderr.String())
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatal("helper process did not release lock in time")
	}

	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:03:00Z",
		Version:   "0.1.0",
	})
	if err != nil {
		t.Fatalf("acquire after helper release: %v", err)
	}
	if err := handle.release(); err != nil {
		t.Fatalf("release after helper exit: %v", err)
	}
}

// TestLockConflictDiagnosticsDuringConcurrentHolderUpdate checks competing lock reports never observe a torn holder record.
func TestLockConflictDiagnosticsDuringConcurrentHolderUpdate(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	holder := lockHolder{
		PID:       4242,
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
		Config:    strings.Repeat("long-config-path-", 16*1024),
	}
	handle, err := acquireLock(paths, holder)
	if err != nil {
		t.Fatalf("acquireLock: %v", err)
	}
	t.Cleanup(func() { _ = handle.release() })

	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := handle.writeHolder(holder); err != nil {
				return
			}
		}
	}()
	defer func() {
		close(stop)
		writer.Wait()
	}()

	for attempt := 0; attempt < 200; attempt++ {
		second, err := acquireLock(paths, lockHolder{
			PID:       9999,
			Project:   root,
			StartedAt: "2026-12-14T10:05:00Z",
			Version:   "0.1.0",
		})
		if err == nil {
			_ = second.release()
			t.Fatal("acquireLock succeeded while another handle held the lock")
		}
		if !strings.HasPrefix(err.Error(), "lock-held: ") {
			t.Fatalf("attempt %d error = %q, want lock-held prefix", attempt, err.Error())
		}
		for _, fragment := range []string{
			"pid 4242",
			"started_at 2026-12-14T10:00:00Z",
			"address 127.0.0.1:41731",
		} {
			if !strings.Contains(err.Error(), fragment) {
				t.Fatalf("attempt %d error = %q, want fragment %q", attempt, err.Error(), fragment)
			}
		}
		if strings.Contains(err.Error(), "parse holder record") || strings.Contains(err.Error(), "pid 0") {
			t.Fatalf("attempt %d reported torn holder record: %s", attempt, err.Error())
		}
	}
}

// TestLockCrossProcessConflictDiagnosticsDuringHolderUpdate checks competing processes never observe a torn holder record while the holder rewrites it.
func TestLockCrossProcessConflictDiagnosticsDuringHolderUpdate(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestLockRecordWriterHelperProcess$")
	cmd.Dir = root
	cmd.Env = hostTestIsolatedEnv(t, map[string]string{
		"MERGE_TRAIN_LOCK_WRITER_HELPER": "1",
		"MERGE_TRAIN_LOCK_ROOT":          root,
		"MERGE_TRAIN_LOCK_CONFIG":        paths.Config,
	})
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}

	done := make(chan struct{})
	var waitErr error
	var waitOnce sync.Once
	wait := func() error {
		waitOnce.Do(func() {
			waitErr = cmd.Wait()
			close(done)
		})
		<-done
		return waitErr
	}
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = wait()
	})

	ready := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "lock-record-ready ") {
				ready <- strings.TrimPrefix(line, "lock-record-ready ")
				return
			}
		}
		ready <- ""
	}()
	var pidText string
	select {
	case pidText = <-ready:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatal("helper process did not ready its holder record in time")
	}
	if pidText == "" {
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatalf("helper process exited without ready marker; stderr: %s", stderr.String())
	}
	helperPID, err := strconv.Atoi(pidText)
	if err != nil || helperPID <= 0 {
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatalf("helper ready marker pid %q is not a positive pid: %v", pidText, err)
	}

	for attempt := 0; attempt < 200; attempt++ {
		second, err := acquireLock(paths, lockHolder{
			PID:       os.Getpid(),
			Project:   root,
			StartedAt: "2026-12-14T10:05:00Z",
			Version:   "0.1.0",
		})
		if err == nil {
			_ = second.release()
			t.Fatal("acquireLock succeeded while helper process held the lock")
		}
		if !strings.HasPrefix(err.Error(), "lock-held: ") {
			t.Fatalf("attempt %d error = %q, want lock-held prefix", attempt, err.Error())
		}
		var identified interface{ identifier() string }
		if !errors.As(err, &identified) || identified.identifier() != "lock-held" {
			t.Fatalf("attempt %d error identifier = %v, want lock-held", attempt, identified)
		}
		for _, fragment := range []string{
			fmt.Sprintf("pid %d", helperPID),
			"started_at 2026-12-14T10:00:00Z",
			"address 127.0.0.1:41731",
		} {
			if !strings.Contains(err.Error(), fragment) {
				t.Fatalf("attempt %d error = %q, want fragment %q", attempt, err.Error(), fragment)
			}
		}
		for _, broken := range []string{
			"pid 0",
			"address none",
			"parse holder record",
			"empty holder record",
			"read holder record",
			"missing pid",
		} {
			if strings.Contains(err.Error(), broken) {
				t.Fatalf("attempt %d error = %q, contains broken fragment %q", attempt, err.Error(), broken)
			}
		}
	}

	if err := stdin.Close(); err != nil {
		t.Fatalf("close helper stdin: %v", err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- wait() }()
	select {
	case err := <-waitCh:
		if err != nil {
			t.Fatalf("helper process failed: %v; stderr: %s", err, stderr.String())
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = wait()
		t.Fatal("helper process did not release lock in time")
	}
}

// TestLockHelperProcess holds daemon.lock for its parent cross-process test until stdin closes.
func TestLockHelperProcess(t *testing.T) {
	if os.Getenv("MERGE_TRAIN_LOCK_HELPER") != "1" {
		t.Skip("helper process only")
	}
	root := os.Getenv("MERGE_TRAIN_LOCK_ROOT")
	paths := newRuntimePaths(root, os.Getenv("MERGE_TRAIN_LOCK_CONFIG"))
	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper acquireLock: %v\n", err)
		os.Exit(1)
	}
	envRecord, err := json.Marshal(map[string]string{
		"HOME":                      os.Getenv("HOME"),
		"XDG_CONFIG_HOME":           os.Getenv("XDG_CONFIG_HOME"),
		"MERGE_TRAIN_GLOBAL_CONFIG": os.Getenv("MERGE_TRAIN_GLOBAL_CONFIG"),
		"MERGE_TRAIN_CONFIG":        os.Getenv("MERGE_TRAIN_CONFIG"),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper encode environment: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("lock-env %s\n", envRecord)
	fmt.Printf("lock-acquired %d\n", os.Getpid())
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	if err := handle.release(); err != nil {
		fmt.Fprintf(os.Stderr, "helper release: %v\n", err)
		os.Exit(1)
	}
}

// TestLockRecordWriterHelperProcess holds daemon.lock and rewrites its holder record until stdin closes.
func TestLockRecordWriterHelperProcess(t *testing.T) {
	if os.Getenv("MERGE_TRAIN_LOCK_WRITER_HELPER") != "1" {
		t.Skip("helper process only")
	}
	root := os.Getenv("MERGE_TRAIN_LOCK_ROOT")
	paths := newRuntimePaths(root, os.Getenv("MERGE_TRAIN_LOCK_CONFIG"))
	holder := lockHolder{
		PID:       os.Getpid(),
		Project:   root,
		StartedAt: "2026-12-14T10:00:00Z",
		Version:   "0.1.0",
		Address:   "127.0.0.1:41731",
		Config:    strings.Repeat("long-config-path-", 16*1024),
	}
	handle, err := acquireLock(paths, holder)
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper acquireLock: %v\n", err)
		os.Exit(1)
	}
	data, err := encodeLockHolder(holder)
	if err != nil {
		_ = handle.release()
		fmt.Fprintf(os.Stderr, "helper encode holder: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("lock-record-ready %d\n", holder.PID)

	stop := make(chan struct{})
	go func() {
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
		close(stop)
	}()
	for {
		select {
		case <-stop:
			if err := handle.release(); err != nil {
				fmt.Fprintf(os.Stderr, "helper release: %v\n", err)
				os.Exit(1)
			}
			return
		default:
		}
		if err := withLockHolderRecord(handle.file, syscall.F_WRLCK, func() error {
			return writeLockHolderData(handle.file, data)
		}); err != nil {
			_ = handle.release()
			fmt.Fprintf(os.Stderr, "helper update holder: %v\n", err)
			os.Exit(1)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func lockInode(t *testing.T, name string) uint64 {
	t.Helper()
	info, err := os.Stat(name)
	if err != nil {
		t.Fatalf("stat %s: %v", name, err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat %s has unexpected system type %T", name, info.Sys())
	}
	return stat.Ino
}
