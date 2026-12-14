package host

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"

	"github.com/wangzw/merge-train/internal/version"
)

type portInUseError struct {
	cause error
}

func (e *portInUseError) Error() string {
	return "port-in-use: " + e.cause.Error()
}

func (e *portInUseError) Unwrap() error {
	return e.cause
}

func (e *portInUseError) identifier() string {
	return "port-in-use"
}

func mapServeDriveError(err error, backupPath string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, db.ErrMigrationFailed) {
		return wrapMigrationError(err, backupPath)
	}
	if errors.Is(err, syscall.EADDRINUSE) {
		return &portInUseError{cause: err}
	}
	return err
}

func mapRuntimePermissionError(operation, path string, err error) error {
	if hostIsPermissionError(err) {
		return &hostSetupPermissionError{operation: operation, path: path, err: err}
	}
	return err
}

func combineServeResult(primary error, cleanup ...error) error {
	failures := make([]error, 0, 1+len(cleanup))
	if primary != nil {
		failures = append(failures, primary)
	}
	for _, err := range cleanup {
		if err != nil {
			failures = append(failures, err)
		}
	}
	switch len(failures) {
	case 0:
		return nil
	case 1:
		return failures[0]
	default:
		return errors.Join(failures...)
	}
}

func runServe(ctx context.Context, _ parsedCommand, paths runtimePaths) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	startedAt := time.Now().UTC().Format(time.RFC3339)
	if err := ensureRuntimeDir(paths); err != nil {
		return mapRuntimePermissionError("create runtime directory", paths.Dir, err)
	}
	handle, err := acquireLock(paths, lockHolder{
		PID:       os.Getpid(),
		Project:   paths.Root,
		StartedAt: startedAt,
		Version:   version.Version,
	})
	if err != nil {
		return err
	}
	defer func() {
		if handle == nil {
			return
		}
		if releaseErr := handle.release(); releaseErr != nil {
			err = combineServeResult(err, releaseErr)
		}
	}()
	if err := prepareRuntimeLayout(paths); err != nil {
		return mapRuntimePermissionError("prepare runtime directory", paths.Dir, err)
	}
	registry, snapshot, err := loadValidatedConfig(ctx, paths, true)
	if err != nil {
		return err
	}
	if err := handle.update(lockHolder{
		Address: snapshot.ListenAddress,
		Config:  snapshot.Path,
	}); err != nil {
		return err
	}
	fingerprint, err := computeFingerprint(registry)
	if err != nil {
		return err
	}
	backupPath, err := maybeBackupDatabase(paths.Database, paths.Fingerprint, paths.Backups, snapshot.BackupKeep, time.Now().UTC(), fingerprint)
	if err != nil {
		return err
	}
	supplyServeMetrics(registry, snapshot)
	driveErr := registry.Drive(ctx, core.Drive{
		Depth:        core.StageServe,
		Participants: serveParticipants(snapshot),
		Action: func(actionCtx context.Context, _ *core.Registry) error {
			return serveAction(actionCtx, paths, snapshot, fingerprint)
		},
	})
	if driveErr != nil {
		driveErr = mapServeDriveError(driveErr, backupPath)
	}
	removeErr := removeRuntimeRecord(paths)
	releaseErr := handle.release()
	handle = nil
	if removeErr != nil {
		removeErr = fmt.Errorf("remove runtime record: %w", removeErr)
	}
	if releaseErr != nil {
		releaseErr = fmt.Errorf("release daemon lock: %w", releaseErr)
	}
	return combineServeResult(driveErr, removeErr, releaseErr)
}
