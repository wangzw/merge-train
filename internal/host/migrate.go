package host

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/core"
	sqlite "github.com/vislake/speed/pkg/db/sqlite"
	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/train"
)

func runMigrate(ctx context.Context, _ parsedCommand, paths runtimePaths) (err error) {
	if err := setupPermissionError("create runtime directory", paths.Dir, ensureRuntimeDir(paths)); err != nil {
		return err
	}
	lock, err := acquireLock(paths, initialLockHolder(paths))
	if err != nil {
		return setupPermissionError("acquire daemon lock", paths.Lock, err)
	}
	defer func() {
		err = errors.Join(err, lock.release())
	}()
	if err := setupPermissionError("prepare runtime layout", paths.Dir, prepareRuntimeLayout(paths)); err != nil {
		return err
	}
	registry, snapshot, err := loadValidatedConfig(ctx, paths, false)
	if err != nil {
		return err
	}
	if err := lock.update(lockHolder{Address: snapshot.ListenAddress, Config: paths.Config}); err != nil {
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
	return wrapMigrationError(driveMigrations(ctx, registry, paths, fingerprint), backupPath)
}

func driveMigrations(ctx context.Context, registry *core.Registry, paths runtimePaths, fingerprint string) error {
	return registry.Drive(ctx, core.Drive{
		Depth:        core.StageMigrate,
		Participants: []string{speedlog.ModuleName, sqlite.ModuleName},
		DeclaringOnly: []core.Declaration{
			{Name: train.ModuleName, AllResources: true},
		},
		Action: func(context.Context, *core.Registry) error {
			if err := writeFingerprint(paths.Fingerprint, fingerprint); err != nil {
				return setupPermissionError("write schema fingerprint", paths.Fingerprint, err)
			}
			return nil
		},
	})
}
