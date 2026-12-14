ALTER TABLE segments ADD COLUMN check_wait_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE segments ADD COLUMN check_wait_names TEXT NOT NULL DEFAULT '';

CREATE TABLE check_runs_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER,
    segment_id INTEGER NOT NULL,
    check_run_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    app_id INTEGER NOT NULL DEFAULT 0,
    conclusion TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    started DATETIME,
    completed DATETIME,
    CONSTRAINT check_runs_check_run_key UNIQUE (check_run_id),
    CONSTRAINT check_runs_run_check_key UNIQUE (run_id, check_run_id),
    CONSTRAINT check_runs_run_id_fkey FOREIGN KEY (run_id)
        REFERENCES runs (id) ON DELETE CASCADE,
    CONSTRAINT check_runs_segment_id_fkey FOREIGN KEY (segment_id)
        REFERENCES segments (id) ON DELETE CASCADE
);

INSERT INTO check_runs_new (id, run_id, segment_id, check_run_id, name, app_id, conclusion, state, started, completed)
SELECT cr.id, cr.run_id, r.segment_id, cr.check_run_id, cr.name, cr.app_id, cr.conclusion, cr.state, cr.started, cr.completed
FROM check_runs AS cr
JOIN runs AS r ON r.id = cr.run_id;

DROP TABLE check_runs;
ALTER TABLE check_runs_new RENAME TO check_runs;

CREATE INDEX idx_check_runs_name_completed ON check_runs (name, completed);
CREATE INDEX idx_check_runs_segment_id ON check_runs (segment_id);
CREATE INDEX idx_check_runs_run_id ON check_runs (run_id);
