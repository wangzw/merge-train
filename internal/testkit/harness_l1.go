package testkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	yamlv3 "go.yaml.in/yaml/v3"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	speeddb "github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/train"
)

const (
	migrationHostModuleName = "testkit-migration-host"
	migrationHostPrefix     = "MERGETRAINTESTKIT"
)

type l1Driver struct{}

func init() { registerTierDriver(TierL1, l1Driver{}) }

func (l1Driver) start(h *Harness) error {
	if err := h.prepareL1Layout(); err != nil {
		return err
	}
	logFile, logger, err := h.openL1Log()
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.logFile = logFile
	h.killed = false
	h.killDone = nil
	h.killErr = nil
	h.mu.Unlock()

	dsn := h.sqliteDSN()
	if err := h.runTrainMigrations(dsn); err != nil {
		_ = h.closeLogFile()
		return err
	}
	handle, err := openStateDatabase(dsn)
	if err != nil {
		_ = h.closeLogFile()
		return err
	}
	cfg, err := h.trainConfig()
	if err != nil {
		_ = speeddb.Close(handle)
		_ = h.closeLogFile()
		return err
	}
	recorder, _ := metrics.NewWithMeterProvider(h.opt.meterProvider)
	svc, err := train.New(train.Options{
		Config:      cfg,
		RepoRoot:    h.projectDir,
		DB:          handle,
		Logger:      logger,
		Clock:       h.clock,
		Recorder:    recorder,
		GitHubToken: h.opt.githubToken,
	})
	if err != nil {
		_ = speeddb.Close(handle)
		_ = h.closeLogFile()
		return fmt.Errorf("creating train service: %w", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		_ = speeddb.Close(handle)
		_ = h.closeLogFile()
		return fmt.Errorf("starting train service: %w", err)
	}
	h.mu.Lock()
	h.service = svc
	h.gormDB = handle
	h.mu.Unlock()
	return nil
}

func (l1Driver) stop(h *Harness) error {
	h.mu.Lock()
	svc := h.service
	h.service = nil
	h.mu.Unlock()
	if svc == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	return svc.Stop(ctx)
}

func (l1Driver) restart(h *Harness) error {
	driver := l1Driver{}
	if err := driver.stop(h); err != nil {
		return err
	}
	if err := h.closeDBResources(); err != nil {
		return err
	}
	if err := h.closeLogFile(); err != nil {
		return err
	}
	return driver.start(h)
}

func (l1Driver) killNow(h *Harness, _ Hook, fromHandler bool) error {
	h.mu.Lock()
	if h.killed {
		done := h.killDone
		h.mu.Unlock()
		if fromHandler || done == nil {
			return nil
		}
		select {
		case <-done:
		case <-time.After(h.opt.timeout + time.Second):
		}
		return nil
	}
	h.killed = true
	svc := h.service
	h.service = nil
	done := make(chan struct{})
	h.killDone = done
	h.mu.Unlock()

	finish := func() error {
		var stopErr error
		if svc != nil {
			ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
			stopErr = svc.Stop(ctx)
			cancel()
		}
		err := errors.Join(stopErr, h.closeDBResources(), h.closeLogFile())
		h.mu.Lock()
		h.killErr = err
		h.mu.Unlock()
		close(done)
		return err
	}
	if fromHandler {
		go func() { _ = finish() }()
		return nil
	}
	return finish()
}

func (l1Driver) baseURL(*Harness) (string, error) {
	return "", errors.New("BaseURL is not available for L1 harnesses: L1 does not expose HTTP")
}

func (l1Driver) waitIdle(h *Harness) error {
	h.mu.Lock()
	svc := h.service
	h.mu.Unlock()
	if svc == nil {
		return errors.New("train service is not running")
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	return svc.WaitIdle(ctx)
}

func (h *Harness) prepareL1Layout() error {
	dir := filepath.Join(h.projectDir, ".merge-train")
	for _, path := range []string{dir, h.logsDir, filepath.Join(dir, "backups"), filepath.Join(dir, "tmp"), filepath.Join(dir, "worktrees")} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			return fmt.Errorf("creating runtime directory %s: %w", path, err)
		}
	}
	gitignore := filepath.Join(dir, ".gitignore")
	if _, err := os.Stat(gitignore); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(gitignore, []byte("*\n!.gitignore\n"), 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", gitignore, err)
		}
	} else if err != nil {
		return fmt.Errorf("inspecting %s: %w", gitignore, err)
	}
	rendered, err := yamlv3.Marshal(h.configDoc)
	if err != nil {
		return fmt.Errorf("encoding project configuration: %w", err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(configPath, rendered, 0o644); err != nil {
		return fmt.Errorf("writing %s: %w", configPath, err)
	}
	return nil
}

func (h *Harness) openL1Log() (*os.File, *slog.Logger, error) {
	file, err := os.OpenFile(h.logPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("opening harness log: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(file, &slog.HandlerOptions{Level: slog.LevelInfo}))
	logger.Info("testkit harness starting", "tier", "L1", "project", h.projectDir)
	return file, logger, nil
}

func (h *Harness) sqliteDSN() string {
	return h.stateDB + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
}

func openStateDatabase(dsn string) (*gorm.DB, error) {
	handle, err := gorm.Open(sqlite.Dialector(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return nil, fmt.Errorf("opening state database: %w", err)
	}
	return handle, nil
}

func (h *Harness) runTrainMigrations(dsn string) error {
	locator := filepath.Join(h.tempDir, "migration-config.json")
	body, err := json.Marshal(map[string]any{
		"db": map[string]any{"sqlite": map[string]any{"dsn": dsn}},
	})
	if err != nil {
		return fmt.Errorf("encoding migration configuration: %w", err)
	}
	if err := os.WriteFile(locator, body, 0o600); err != nil {
		return fmt.Errorf("writing migration configuration: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	defer cancel()
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(jsonformat.Module())
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name: migrationHostModuleName,
		Resources: []any{speedconfig.HostIdentity{
			Prefix:         migrationHostPrefix,
			DefaultLocator: "file://" + filepath.ToSlash(locator),
		}},
	})
	reg.Register(sqlite.Module())
	reg.Register(train.Module())
	reader, err := speedconfig.Load(ctx, reg, nil)
	if err != nil {
		return fmt.Errorf("loading migration configuration: %w", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	if err := reg.Drive(ctx, core.Drive{
		Depth:        core.StageMigrate,
		Participants: []string{sqlite.ModuleName},
		DeclaringOnly: []core.Declaration{
			{Name: train.ModuleName, AllResources: true},
		},
	}); err != nil {
		return fmt.Errorf("running train migrations: %w", err)
	}
	return nil
}

func (h *Harness) trainConfig() (train.Config, error) {
	doc := h.configDoc
	cfg := train.Config{
		DefaultTarget:    "main",
		AllowedTargets:   []string{"main"},
		MaxTargets:       64,
		TrainCapacity:    8,
		PollInterval:     20 * time.Second,
		FailureTimeout:   30 * time.Minute,
		HistoryRetention: 90 * 24 * time.Hour,
		EventRetention:   90 * 24 * time.Hour,
		CleanupInterval:  time.Hour,
		GitHub: train.GitHubConfig{
			Owner:   h.githubOwner,
			Repo:    h.githubRepo,
			BaseURL: h.fake.URL(),
		},
	}
	var err error
	if cfg.DefaultTarget, err = configStringValue(doc, "train.default-target", cfg.DefaultTarget); err != nil {
		return train.Config{}, err
	}
	if allowed, present, err := configStringsValue(doc, "train.allowed-targets"); err != nil {
		return train.Config{}, err
	} else if present {
		cfg.AllowedTargets = allowed
	}
	if cfg.MaxTargets, err = configIntValue(doc, "train.max-targets", cfg.MaxTargets); err != nil {
		return train.Config{}, err
	}
	if cfg.TrainCapacity, err = configIntValue(doc, "train.train-capacity", cfg.TrainCapacity); err != nil {
		return train.Config{}, err
	}
	if cfg.PollInterval, err = configDurationValue(doc, "train.poll-interval", cfg.PollInterval); err != nil {
		return train.Config{}, err
	}
	if cfg.FailureTimeout, err = configDurationValue(doc, "train.failure-timeout", cfg.FailureTimeout); err != nil {
		return train.Config{}, err
	}
	if cfg.MaxConcurrentJobs, err = configIntPtrValue(doc, "train.max-concurrent-jobs"); err != nil {
		return train.Config{}, err
	}
	if labels, present, err := configStringsValue(doc, "train.self-hosted-labels"); err != nil {
		return train.Config{}, err
	} else if present {
		cfg.SelfHostedLabels = labels
	}
	if cfg.HistoryRetention, err = configDurationValue(doc, "train.history-retention", cfg.HistoryRetention); err != nil {
		return train.Config{}, err
	}
	if cfg.EventRetention, err = configDurationValue(doc, "train.event-retention", cfg.EventRetention); err != nil {
		return train.Config{}, err
	}
	if cfg.CleanupInterval, err = configDurationValue(doc, "train.cleanup-interval", cfg.CleanupInterval); err != nil {
		return train.Config{}, err
	}
	return cfg, nil
}
