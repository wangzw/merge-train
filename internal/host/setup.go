package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/wangzw/merge-train/internal/version"
)

type setupSystemInfo struct {
	HomeDir    string
	GOOS       string
	Executable string
	UID        int
}

func runSetup(ctx context.Context, cmd parsedCommand, paths runtimePaths, globalConfigPath string, info setupSystemInfo, stdout io.Writer) (err error) {
	if stdout == nil {
		stdout = io.Discard
	}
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
	global, err := readGlobalConfig(globalConfigPath)
	if err != nil {
		return err
	}
	if _, err := ensureProjectConfig(paths, cmd.Setup, global); err != nil {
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
	if err := wrapMigrationError(driveMigrations(ctx, registry, paths, fingerprint), backupPath); err != nil {
		return err
	}
	if cmd.Setup.MCP {
		if err := mergeMCPConfig(mcpMergeOptions{
			Path:       paths.MCP,
			ClientName: snapshot.MCPClientName,
			URL:        snapshot.MCPURL,
		}); err != nil {
			return err
		}
	}
	if snapshot.Daemon != "none" {
		result, err := writeManagedConfig(managedConfigOptions{
			ProjectRoot: paths.Root,
			ConfigPath:  paths.Config,
			LogsDir:     paths.Logs,
			Daemon:      snapshot.Daemon,
			LabelPrefix: global.DaemonLabelPrefix,
			BinaryPath:  info.Executable,
			GOOS:        info.GOOS,
			HomeDir:     info.HomeDir,
			UID:         info.UID,
		})
		if err != nil {
			return err
		}
		if err := printManagedCommands(stdout, result); err != nil {
			return err
		}
	}
	return nil
}

func initialLockHolder(paths runtimePaths) lockHolder {
	return lockHolder{
		PID:       os.Getpid(),
		Project:   paths.Root,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Version:   version.Version,
	}
}

func setupPermissionError(operation, path string, err error) error {
	if err == nil || !hostIsPermissionError(err) {
		return err
	}
	var existing *hostSetupPermissionError
	if errors.As(err, &existing) {
		return err
	}
	return &hostSetupPermissionError{operation: operation, path: path, err: err}
}

func printManagedCommands(w io.Writer, result managedConfigResult) error {
	for _, command := range result.LoadCommands {
		if _, err := fmt.Fprintln(w, command); err != nil {
			return fmt.Errorf("write managed load command: %w", err)
		}
	}
	for _, command := range result.UnloadCommands {
		if _, err := fmt.Fprintln(w, command); err != nil {
			return fmt.Errorf("write managed unload command: %w", err)
		}
	}
	return nil
}
