ALTER TABLE targets ADD COLUMN cleaned_event_id INTEGER NOT NULL DEFAULT 0;

UPDATE targets
SET cleaned_event_id = (
    SELECT MIN(id) - 1 FROM events
    WHERE events.repo = targets.repo AND events.target = targets.target
)
WHERE EXISTS (
    SELECT 1 FROM events
    WHERE events.repo = targets.repo AND events.target = targets.target
);

UPDATE targets
SET cleaned_event_id = last_cursor
WHERE NOT EXISTS (
    SELECT 1 FROM events
    WHERE events.repo = targets.repo AND events.target = targets.target
);
