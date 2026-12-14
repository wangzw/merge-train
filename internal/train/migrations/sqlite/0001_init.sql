CREATE TABLE targets (
    repo TEXT NOT NULL,
    target TEXT NOT NULL,
    target_head TEXT NOT NULL DEFAULT '',
    next_base TEXT NOT NULL DEFAULT '',
    last_landed_head TEXT NOT NULL DEFAULT '',
    last_cursor INTEGER NOT NULL DEFAULT 0,
    observed_at DATETIME,
    invalid_at DATETIME,
    broken_at DATETIME,
    broken_head TEXT NOT NULL DEFAULT '',
    broken_detail TEXT NOT NULL DEFAULT '',
    broken_last_passed TEXT NOT NULL DEFAULT '',
    fix_segment_id INTEGER,
    paused BOOLEAN NOT NULL DEFAULT 0,
    paused_since DATETIME,
    paused_reason TEXT NOT NULL DEFAULT '',
    updated DATETIME NOT NULL,
    CONSTRAINT targets_repo_target_key UNIQUE (repo, target)
);

CREATE TABLE segments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    target TEXT NOT NULL,
    branch TEXT NOT NULL,
    kind TEXT NOT NULL,
    base TEXT NOT NULL,
    head TEXT NOT NULL,
    tag TEXT NOT NULL DEFAULT '',
    requested_by TEXT NOT NULL,
    state TEXT NOT NULL,
    check_pr INTEGER,
    accepted_at DATETIME NOT NULL,
    ended DATETIME,
    why TEXT NOT NULL DEFAULT '',
    accepted_failure BOOLEAN NOT NULL DEFAULT 0,
    accept_reason TEXT NOT NULL DEFAULT '',
    failed_at DATETIME,
    diff_files TEXT NOT NULL DEFAULT ''
);

CREATE UNIQUE INDEX idx_segments_repo_branch_open
    ON segments (repo, branch) WHERE ended IS NULL;
CREATE INDEX idx_segments_target_state_id ON segments (target, state, id);
CREATE INDEX idx_segments_ended ON segments (ended);

CREATE TABLE runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    segment_id INTEGER NOT NULL,
    github_run_id INTEGER NOT NULL,
    run_attempt INTEGER NOT NULL DEFAULT 1,
    url TEXT NOT NULL DEFAULT '',
    started DATETIME,
    ended DATETIME,
    verdict TEXT NOT NULL DEFAULT '',
    demand_json TEXT NOT NULL DEFAULT '',
    conclusion TEXT NOT NULL DEFAULT '',
    failed_jobs TEXT NOT NULL DEFAULT '',
    failed_tests TEXT NOT NULL DEFAULT '',
    CONSTRAINT runs_github_run_attempt_key UNIQUE (github_run_id, run_attempt),
    CONSTRAINT runs_segment_id_fkey FOREIGN KEY (segment_id)
        REFERENCES segments (id) ON DELETE CASCADE
);

CREATE INDEX idx_runs_segment_id ON runs (segment_id);
CREATE INDEX idx_runs_started ON runs (started);
CREATE INDEX idx_runs_ended ON runs (ended);

CREATE TABLE check_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL,
    check_run_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    app_id INTEGER NOT NULL DEFAULT 0,
    conclusion TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    started DATETIME,
    completed DATETIME,
    CONSTRAINT check_runs_run_check_key UNIQUE (run_id, check_run_id),
    CONSTRAINT check_runs_run_id_fkey FOREIGN KEY (run_id)
        REFERENCES runs (id) ON DELETE CASCADE
);

CREATE INDEX idx_check_runs_name_completed ON check_runs (name, completed);

CREATE TABLE failures (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    segment_id INTEGER NOT NULL,
    run_id INTEGER,
    source TEXT NOT NULL,
    check_name TEXT NOT NULL,
    app_id INTEGER NOT NULL DEFAULT 0,
    context TEXT NOT NULL DEFAULT '',
    test TEXT NOT NULL DEFAULT '',
    job TEXT NOT NULL DEFAULT '',
    conclusion TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    log_url TEXT NOT NULL DEFAULT '',
    target_url TEXT NOT NULL DEFAULT '',
    evidence TEXT NOT NULL DEFAULT '',
    diff_files_json TEXT NOT NULL DEFAULT '',
    diff_file_count INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT failures_segment_id_fkey FOREIGN KEY (segment_id)
        REFERENCES segments (id) ON DELETE CASCADE,
    CONSTRAINT failures_run_id_fkey FOREIGN KEY (run_id)
        REFERENCES runs (id) ON DELETE CASCADE
);

CREATE INDEX idx_failures_run_id ON failures (run_id);
CREATE INDEX idx_failures_segment_id ON failures (segment_id);

CREATE TABLE actions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    target TEXT NOT NULL,
    kind TEXT NOT NULL,
    intent TEXT NOT NULL,
    result TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    created DATETIME NOT NULL,
    finished DATETIME
);

CREATE INDEX idx_actions_status_created ON actions (status, created);

CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    target TEXT NOT NULL,
    at DATETIME NOT NULL,
    type TEXT NOT NULL,
    payload TEXT NOT NULL
);

CREATE INDEX idx_events_target_id ON events (target, id);
CREATE INDEX idx_events_at ON events (at);
