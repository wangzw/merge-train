package host

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
)

const (
	lockHolderRegionStart = int64(1 << 30)
	lockHolderRegionLen   = int64(1)
)

var lockRecordMu sync.Mutex

type lockHolder struct {
	PID       int    `json:"pid"`
	Project   string `json:"project"`
	StartedAt string `json:"started_at"`
	Version   string `json:"version"`
	Address   string `json:"address,omitempty"`
	Config    string `json:"config,omitempty"`
}

type lockHandle struct {
	mu       sync.Mutex
	file     *os.File
	holder   lockHolder
	released bool
}

type lockHeldError struct {
	holder lockHolder
	detail string
}

func (*lockHeldError) identifier() string {
	return "lock-held"
}

func (e *lockHeldError) Error() string {
	address := e.holder.Address
	if address == "" {
		address = "none"
	}
	message := fmt.Sprintf(
		"lock-held: daemon.lock held by pid %d (started_at %s, address %s)",
		e.holder.PID,
		e.holder.StartedAt,
		address,
	)
	if e.detail != "" {
		message += ": " + e.detail
	}
	return message
}

func acquireLock(paths runtimePaths, holder lockHolder) (*lockHandle, error) {
	file, err := os.OpenFile(paths.Lock, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open lock file %s: %w", paths.Lock, err)
	}
	data, err := encodeLockHolder(holder)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("write lock holder to %s: %w", paths.Lock, err)
	}
	lockRecordMu.Lock()
	lockedRecord := false
	closeFile := true
	defer func() {
		if lockedRecord {
			_ = setLockHolderRegion(file, syscall.F_UNLCK)
		}
		if closeFile {
			_ = file.Close()
		}
		lockRecordMu.Unlock()
	}()
	if err := setLockHolderRegion(file, syscall.F_WRLCK); err != nil {
		return nil, fmt.Errorf("lock holder record %s: %w", paths.Lock, err)
	}
	lockedRecord = true
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			conflict, detail := readLockHolderLocked(file)
			return nil, &lockHeldError{holder: conflict, detail: detail}
		}
		return nil, fmt.Errorf("lock %s: %w", paths.Lock, err)
	}
	if err := writeLockHolderData(file, data); err != nil {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		return nil, fmt.Errorf("write lock holder to %s: %w", paths.Lock, err)
	}
	closeFile = false
	return &lockHandle{file: file, holder: holder}, nil
}

func (h *lockHandle) update(holder lockHolder) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.released || h.file == nil {
		return errors.New("lock handle is released")
	}
	merged := h.holder
	if holder.PID != 0 {
		merged.PID = holder.PID
	}
	if holder.Project != "" {
		merged.Project = holder.Project
	}
	if holder.StartedAt != "" {
		merged.StartedAt = holder.StartedAt
	}
	if holder.Version != "" {
		merged.Version = holder.Version
	}
	if holder.Address != "" {
		merged.Address = holder.Address
	}
	if holder.Config != "" {
		merged.Config = holder.Config
	}
	if err := h.writeHolder(merged); err != nil {
		return fmt.Errorf("update lock holder: %w", err)
	}
	h.holder = merged
	return nil
}

func (h *lockHandle) release() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.released || h.file == nil {
		return nil
	}
	fd := int(h.file.Fd())
	unlockErr := syscall.Flock(fd, syscall.LOCK_UN)
	lockRecordMu.Lock()
	closeErr := h.file.Close()
	lockRecordMu.Unlock()
	h.file = nil
	h.released = true
	if unlockErr != nil {
		unlockErr = fmt.Errorf("unlock daemon lock: %w", unlockErr)
	}
	if closeErr != nil {
		closeErr = fmt.Errorf("close daemon lock: %w", closeErr)
	}
	return errors.Join(unlockErr, closeErr)
}

func setLockHolderRegion(file *os.File, lockType int16) error {
	record := syscall.Flock_t{
		Type:   lockType,
		Whence: io.SeekStart,
		Start:  lockHolderRegionStart,
		Len:    lockHolderRegionLen,
	}
	for {
		err := syscall.FcntlFlock(file.Fd(), syscall.F_SETLKW, &record)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return err
	}
}

func withLockHolderRecord(file *os.File, lockType int16, fn func() error) error {
	lockRecordMu.Lock()
	defer lockRecordMu.Unlock()
	if err := setLockHolderRegion(file, lockType); err != nil {
		return err
	}
	fnErr := fn()
	unlockErr := setLockHolderRegion(file, syscall.F_UNLCK)
	return errors.Join(fnErr, unlockErr)
}

func encodeLockHolder(holder lockHolder) ([]byte, error) {
	data, err := json.MarshalIndent(holder, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func writeLockHolderData(file *os.File, data []byte) error {
	if err := file.Truncate(0); err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := file.Write(data)
	return err
}

func (h *lockHandle) writeHolder(holder lockHolder) error {
	data, err := encodeLockHolder(holder)
	if err != nil {
		return err
	}
	return withLockHolderRecord(h.file, syscall.F_WRLCK, func() error {
		return writeLockHolderData(h.file, data)
	})
}

func readLockHolder(file *os.File) (lockHolder, string) {
	var holder lockHolder
	var detail string
	if err := withLockHolderRecord(file, syscall.F_RDLCK, func() error {
		holder, detail = readLockHolderLocked(file)
		return nil
	}); err != nil {
		return lockHolder{}, fmt.Sprintf("lock holder record: %v", err)
	}
	return holder, detail
}

func readLockHolderLocked(file *os.File) (lockHolder, string) {
	var holder lockHolder
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return holder, fmt.Sprintf("read holder record: %v", err)
	}
	data, err := io.ReadAll(io.LimitReader(file, 1<<20))
	if err != nil {
		return holder, fmt.Sprintf("read holder record: %v", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return lockHolder{}, "read holder record: empty holder record"
	}
	if err := json.Unmarshal(data, &holder); err != nil {
		return lockHolder{}, fmt.Sprintf("parse holder record: %v", err)
	}
	if holder.PID == 0 {
		return lockHolder{}, "parse holder record: missing pid"
	}
	return holder, ""
}
