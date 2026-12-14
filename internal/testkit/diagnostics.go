package testkit

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
)

func (h *Harness) diagnostics() string {
	var b strings.Builder
	b.WriteString("== harness diagnostics ==\n")
	fmt.Fprintf(&b, "tier: %d\n", int(h.opt.tier))
	fmt.Fprintf(&b, "project: %s\n", h.projectDir)
	fmt.Fprintf(&b, "state.db: %s\n", h.stateDB)

	b.WriteString("== state snapshot ==\n")
	lines, err := h.stateSnapshotLines()
	if err != nil {
		fmt.Fprintf(&b, "state snapshot unavailable: %v\n", err)
	} else {
		for _, line := range lines {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}

	b.WriteString("== events tail ==\n")
	ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
	_, rawEvents, eventErr := h.readEventTail(ctx, eventTailLimit)
	cancel()
	if eventErr != nil {
		fmt.Fprintf(&b, "events tail unavailable: %v\n", eventErr)
	} else {
		for _, raw := range rawEvents {
			b.WriteString(string(raw))
			b.WriteByte('\n')
		}
	}

	b.WriteString("== fake GitHub requests tail ==\n")
	if h.fake == nil {
		b.WriteString("fake GitHub: not configured\n")
		return b.String()
	}
	requests := h.fake.Requests()
	start := 0
	if len(requests) > eventTailLimit {
		start = len(requests) - eventTailLimit
	}
	for _, request := range requests[start:] {
		fmt.Fprintf(&b, "#%d %s %s -> %d route=%s modelled=%t\n",
			request.Seq, request.Method, request.Path, request.Status, request.Route, request.Modelled)
	}
	fmt.Fprintf(&b, "fake GitHub totals: requests=%d unmodelled=%d unconsumed_faults=%d handler_errors=%d\n",
		len(requests), len(h.fake.Unmodelled()), len(h.fake.UnconsumedFaults()), len(h.fake.Errors()))
	return b.String()
}

func (h *Harness) stateSnapshotLines() ([]string, error) {
	if _, err := os.Stat(h.stateDB); err != nil {
		return nil, err
	}
	var lines []string
	err := withReadOnlySQLite(h.stateDB, func(db *sql.DB) error {
		ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
		defer cancel()
		targetLines, err := queryTargetLines(ctx, db)
		if err != nil {
			return err
		}
		lines = append(lines, targetLines...)
		segmentLines, err := querySegmentLines(ctx, db)
		if err != nil {
			return err
		}
		lines = append(lines, segmentLines...)
		actionLines, err := queryActionLines(ctx, db)
		if err != nil {
			return err
		}
		lines = append(lines, actionLines...)
		return nil
	})
	return lines, err
}

func queryTargetLines(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT target, target_head, next_base, last_landed_head, last_cursor, paused, "+
			"COALESCE(CAST(invalid_at AS TEXT), ''), COALESCE(CAST(broken_at AS TEXT), '') FROM targets ORDER BY target")
	if err != nil {
		return nil, fmt.Errorf("reading targets: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var target, head, nextBase, lastLanded, invalidAt, brokenAt string
		var cursor int64
		var paused int
		if err := rows.Scan(&target, &head, &nextBase, &lastLanded, &cursor, &paused, &invalidAt, &brokenAt); err != nil {
			return nil, fmt.Errorf("scanning target: %w", err)
		}
		lines = append(lines, fmt.Sprintf("target=%s head=%s next_base=%s last_landed=%s cursor=%d paused=%d invalid_at=%s broken_at=%s",
			target, head, nextBase, lastLanded, cursor, paused, invalidAt, brokenAt))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading targets: %w", err)
	}
	if len(lines) == 0 {
		lines = append(lines, "targets: none")
	}
	return lines, nil
}

func querySegmentLines(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT id, target, branch, kind, state, base, head, COALESCE(CAST(check_pr AS TEXT), ''), "+
			"COALESCE(CAST(ended AS TEXT), '') FROM segments ORDER BY id DESC LIMIT ?", eventTailLimit)
	if err != nil {
		return nil, fmt.Errorf("reading segments: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var id int64
		var target, branch, kind, state, base, head, checkPR, ended string
		if err := rows.Scan(&id, &target, &branch, &kind, &state, &base, &head, &checkPR, &ended); err != nil {
			return nil, fmt.Errorf("scanning segment: %w", err)
		}
		lines = append(lines, fmt.Sprintf("segment=%d target=%s branch=%s kind=%s state=%s base=%s head=%s check_pr=%s ended=%s",
			id, target, branch, kind, state, base, head, checkPR, ended))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading segments: %w", err)
	}
	reverseLines(lines)
	if len(lines) == 0 {
		lines = append(lines, "segments: none")
	}
	return lines, nil
}

func queryActionLines(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT id, target, kind, status FROM actions ORDER BY id DESC LIMIT ?", eventTailLimit)
	if err != nil {
		return nil, fmt.Errorf("reading actions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var id int64
		var target, kind, status string
		if err := rows.Scan(&id, &target, &kind, &status); err != nil {
			return nil, fmt.Errorf("scanning action: %w", err)
		}
		lines = append(lines, fmt.Sprintf("action=%d target=%s kind=%s status=%s", id, target, kind, status))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading actions: %w", err)
	}
	reverseLines(lines)
	if len(lines) == 0 {
		lines = append(lines, "actions: none")
	}
	return lines, nil
}

func reverseLines(lines []string) {
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
}
