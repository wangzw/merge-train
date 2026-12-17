package train

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
)

const cleanupBatchSize = 1000

type cleanupLoop struct {
	db               *gorm.DB
	clock            clock.Clock
	logger           *slog.Logger
	historyRetention time.Duration
	eventRetention   time.Duration
	interval         time.Duration

	controlMu sync.Mutex
	roundMu   sync.Mutex
	mu        sync.Mutex
	started   bool
	cancel    context.CancelFunc
	done      chan struct{}
	roundDone chan struct{}
}

type cleanupStats struct {
	segments int64
	actions  int64
	events   int64
	batches  int
	maxBatch int
}

type cleanupDelete struct {
	table string
	where string
	args  []any
}

func newCleanupLoop(s *Service) *cleanupLoop {
	loop := &cleanupLoop{
		clock:            clock.Real(),
		logger:           slog.Default(),
		historyRetention: defaultHistoryRetention,
		eventRetention:   defaultEventRetention,
		interval:         defaultCleanupInterval,
	}
	if s == nil {
		return loop
	}
	loop.db = s.db
	if s.clock != nil {
		loop.clock = s.clock
	}
	if s.logger != nil {
		loop.logger = s.logger
	}
	if s.cfg.HistoryRetention > 0 {
		loop.historyRetention = s.cfg.HistoryRetention
	}
	if s.cfg.EventRetention > 0 {
		loop.eventRetention = s.cfg.EventRetention
	}
	if s.cfg.CleanupInterval > 0 {
		loop.interval = s.cfg.CleanupInterval
	}
	return loop
}

func (l *cleanupLoop) Start(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	l.controlMu.Lock()
	defer l.controlMu.Unlock()

	l.mu.Lock()
	if l.started {
		l.mu.Unlock()
		return nil
	}
	if l.db == nil {
		l.mu.Unlock()
		return errors.New("train: cleanup database is not configured")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	l.started = true
	l.cancel = cancel
	l.done = done
	l.mu.Unlock()

	go func() {
		defer close(done)
		l.loop(runCtx)
	}()
	return nil
}

func (l *cleanupLoop) Stop(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	l.controlMu.Lock()
	defer l.controlMu.Unlock()

	l.mu.Lock()
	if !l.started {
		l.mu.Unlock()
		return nil
	}
	cancel := l.cancel
	done := l.done
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	l.mu.Lock()
	if l.done == done {
		l.started = false
		l.cancel = nil
		l.done = nil
	}
	l.mu.Unlock()
	return nil
}

func (l *cleanupLoop) WaitIdle(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		l.mu.Lock()
		done := l.roundDone
		l.mu.Unlock()
		if done == nil {
			return nil
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *cleanupLoop) loop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.clock.After(l.interval):
		}
		if ctx.Err() != nil {
			return
		}
		_ = l.runOnce(ctx)
		if ctx.Err() != nil {
			return
		}
	}
}

func (l *cleanupLoop) runOnce(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	l.roundMu.Lock()
	defer l.roundMu.Unlock()

	done := make(chan struct{})
	l.mu.Lock()
	l.roundDone = done
	l.mu.Unlock()
	_, err := l.runRound(ctx)
	l.mu.Lock()
	l.roundDone = nil
	l.mu.Unlock()
	close(done)

	if err == nil {
		return nil
	}
	if ctx.Err() == nil && l.logger != nil {
		l.logger.Error("train retention cleanup failed", "error", err)
	}
	return err
}

func (l *cleanupLoop) runRound(ctx context.Context) (cleanupStats, error) {
	var stats cleanupStats
	if l == nil || l.db == nil {
		return stats, errors.New("train: cleanup database is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	now := l.clock.Now().UTC()
	historyCutoff := now.Add(-l.historyRetention)
	eventCutoff := now.Add(-l.eventRetention)
	steps := []cleanupDelete{
		{
			table: "segments",
			where: "state IN ? AND ended IS NOT NULL AND ended < ?",
			args:  []any{[]string{"landed", "voided"}, historyCutoff},
		},
		{
			table: "actions",
			where: "status IN ? AND finished IS NOT NULL AND finished < ?",
			args:  []any{[]string{"done", "failed"}, historyCutoff},
		},
		{
			table: "events",
			where: "at < ?",
			args:  []any{eventCutoff},
		},
	}

	for _, step := range steps {
		var (
			deleted  int64
			batches  int
			maxBatch int
			err      error
		)
		if step.table == "events" {
			deleted, batches, maxBatch, err = l.deleteEventsInBatches(ctx, step.where, step.args...)
		} else {
			deleted, batches, maxBatch, err = l.deleteInBatches(ctx, step.table, step.where, step.args...)
		}
		if err != nil {
			return stats, fmt.Errorf("delete expired %s: %w", step.table, err)
		}
		switch step.table {
		case "segments":
			stats.segments = deleted
		case "actions":
			stats.actions = deleted
		case "events":
			stats.events = deleted
		}
		stats.batches += batches
		if maxBatch > stats.maxBatch {
			stats.maxBatch = maxBatch
		}
	}
	return stats, nil
}

func (l *cleanupLoop) deleteInBatches(ctx context.Context, table, where string, args ...any) (int64, int, int, error) {
	var deleted int64
	var batches int
	var maxBatch int
	for {
		if err := ctx.Err(); err != nil {
			return deleted, batches, maxBatch, err
		}
		var ids []int64
		err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			selected, err := selectCleanupIDs(tx, table, where, args...)
			if err != nil {
				return err
			}
			ids = selected
			if len(ids) == 0 {
				return nil
			}
			return tx.Exec("DELETE FROM "+table+" WHERE id IN ?", ids).Error
		})
		if err != nil {
			return deleted, batches, maxBatch, err
		}
		if len(ids) == 0 {
			return deleted, batches, maxBatch, nil
		}
		deleted += int64(len(ids))
		batches++
		if len(ids) > maxBatch {
			maxBatch = len(ids)
		}
		if len(ids) < cleanupBatchSize {
			return deleted, batches, maxBatch, nil
		}
	}
}

type cleanupEventRef struct {
	ID     int64  `gorm:"column:id"`
	Repo   string `gorm:"column:repo"`
	Target string `gorm:"column:target"`
}

type cleanupTargetKey struct {
	repo   string
	target string
}

func (l *cleanupLoop) deleteEventsInBatches(ctx context.Context, where string, args ...any) (int64, int, int, error) {
	var deleted int64
	var batches int
	var maxBatch int
	for {
		if err := ctx.Err(); err != nil {
			return deleted, batches, maxBatch, err
		}
		var rows []cleanupEventRef
		err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Table("events").
				Select("id, repo, target").
				Where(where, args...).
				Order("id ASC").
				Limit(cleanupBatchSize).
				Find(&rows).Error; err != nil {
				return err
			}
			if len(rows) == 0 {
				return nil
			}
			ids := make([]int64, 0, len(rows))
			maxima := make(map[cleanupTargetKey]int64)
			for _, row := range rows {
				ids = append(ids, row.ID)
				key := cleanupTargetKey{repo: row.Repo, target: row.Target}
				if row.ID > maxima[key] {
					maxima[key] = row.ID
				}
			}
			if err := tx.Exec("DELETE FROM events WHERE id IN ?", ids).Error; err != nil {
				return err
			}
			keys := make([]cleanupTargetKey, 0, len(maxima))
			for key := range maxima {
				keys = append(keys, key)
			}
			sort.Slice(keys, func(i, j int) bool {
				if keys[i].repo != keys[j].repo {
					return keys[i].repo < keys[j].repo
				}
				return keys[i].target < keys[j].target
			})
			for _, key := range keys {
				if err := tx.Exec(
					"UPDATE targets SET cleaned_event_id = MAX(cleaned_event_id, ?) WHERE repo = ? AND target = ?",
					maxima[key], key.repo, key.target,
				).Error; err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return deleted, batches, maxBatch, err
		}
		if len(rows) == 0 {
			return deleted, batches, maxBatch, nil
		}
		deleted += int64(len(rows))
		batches++
		if len(rows) > maxBatch {
			maxBatch = len(rows)
		}
		if len(rows) < cleanupBatchSize {
			return deleted, batches, maxBatch, nil
		}
	}
}

func selectCleanupIDs(tx *gorm.DB, table, where string, args ...any) ([]int64, error) {
	var ids []int64
	err := tx.Table(table).
		Where(where, args...).
		Order("id ASC").
		Limit(cleanupBatchSize).
		Pluck("id", &ids).Error
	if err != nil {
		return nil, err
	}
	return ids, nil
}
